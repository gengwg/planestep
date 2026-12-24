# planestep

Gated, one-member-at-a-time changes to a Kubernetes control plane you run yourself.

`planestep` takes a change to the static-pod control plane (an audit policy, an
apiserver flag, an admission config) and applies it to one control-plane member at a
time. Around each member it takes a snapshot, runs your apply command, compares every
changed line with what you declared, and checks that the components really
restarted and are Ready. Then it holds before the next member. Any change you did not
declare, in a file you listed or in any other static-pod manifest, stops the rollout
with the originals still on disk.

It is for bare-metal and other self-managed clusters built with kubeadm or
Kubespray: GPU clouds and platform teams that own the control plane and have to roll
config changes through customer clusters without a managed control plane doing it
for them.

```
$ planestep plan -f audit.yaml        # read-only: preflight, order, gate
$ planestep run  -f audit.yaml        # first member, then holds (exit 3)
$ planestep run  -f audit.yaml        # next member ... until done (exit 0)
$ planestep report  -f audit.yaml     # Markdown change record
$ planestep measure -f audit.yaml --settled   # audit volume per member, first whole hour after
```

## Why

kubeadm writes the control plane as static pods and [does not automate
reconfiguring them](https://kubernetes.io/docs/tasks/administer-cluster/kubeadm/kubeadm-reconfigure/):
the documented procedure is to edit files on each node, "one node at a time to leave
the cluster without downtime". Kubespray inherits the same edge: a changed audit
setting does not reach an existing apiserver manifest without
`upgrade_cluster_setup=true` ([kubespray#9874](https://github.com/kubernetes-sigs/kubespray/issues/9874)),
and a policy-only change needs each apiserver restarted by hand
([kubespray#12112](https://github.com/kubernetes-sigs/kubespray/issues/12112)).

Platforms that reconcile their own control planes solve this inside the platform:
Gardener confines spec changes to a [maintenance time window](https://gardener.cloud/docs/gardener/shoot/shoot_maintenance/),
Cluster API rolls the [`KubeadmControlPlane`](https://cluster-api.sigs.k8s.io/user/guide/lifecycle/rollout)
member by member, and GPU clouds such as [National Compute](https://docs.nationalcompute.com/kubernetes-versions-and-maintenance/)
roll control-plane replicas "one at a time with a health check between replicas"
inside a notice-and-deadline window. A team running kubeadm or Kubespray clusters on
bare metal has none of that, and ends up doing it by hand: snapshot, apply, diff,
check the restart, announce, repeat, per member, per cluster. `planestep` is that
procedure as one tool. See [docs/DESIGN.md](docs/DESIGN.md).

## What it does

For the whole run:

1. **Preflight** (read-only): the API is ready; every member's node is Ready; every
   component in `expect.restart` is Ready on every member; each file in the gate is
   readable (one the spec lists as `allowed` or `required` may not exist yet; `plan`
   says so, and the gate refuses it if the apply does not create it); `count.before`
   holds on every member; with Ansible, each member's host resolves to exactly one
   inventory host. With `members.leaseLast` set, the lease
   holder (a kube-vip VIP, say) is ordered last, and preflight refuses a lease that is
   missing or held by a name that is not a member.
2. **Prepare**, once (optional): for example, refresh Kubespray's fact cache.

For each member, in order:

3. **Health check before each member**: the API, every member's node, and
   `kube-apiserver` plus each `expect.restart` component on every member must be
   Ready. A check retries for up to 60s (the API blips while a VIP moves); if it still
   fails, the run stops with the member left pending, and a rerun continues once the
   cluster is healthy. On resume, the lease is read again, and the run refuses if it
   moved to a pending member that is not last.
4. **Snapshot** each gated file (the ones in `expect.files` and everything else in
   `/etc/kubernetes/manifests`) to `snapshotDir` on the member (atomic copy). A retry
   or resume keeps the first copy, so the snapshot is always the original; a copy left
   by another run is refused, on `--retry-failed` too, until you move it aside.
5. **Apply**: your command, with `{{host}}`/`{{node}}` naming the one member.
6. **Gate**: diff each file against its snapshot. `unchanged` files must not change;
   `allowed`/`required` files may only change lines matching `allow`, or any line when
   `allow` is empty (`plan` says so); optional `sha256` and line `count` checks. A
   manifest the spec does not list must not change, appear or go away. Other files the
   spec does not list are not checked, except those an earlier spec of the same run
   listed. A file that did not exist counts as empty before the apply, so a change can
   add a static pod if the spec lists its manifest. No gated file may be removed.
7. **Restart check**: each component in `expect.restart` must be Ready with a start
   time at or after the last write to any changed file (node clock against node
   file times), so a process that started before the final config landed does not
   count. A change that leaves the manifest identical, like a policy-only edit, still
   has to show a fresh process. Then the step 3 health check runs again on all members.
8. **Watch** (watched members): node readiness and the lease holder sampled before
   the apply, every `watch.interval` during it and once at the end, so the report shows
   whether anything flapped. With `watch.failOnNotReady`, a node that went NotReady
   fails the member.
9. **Hold** before the next member: `exit` (stop with code 3; rerun to continue),
   `prompt`, `command` (exit 0 continues; wire it to an approval, a ticket or a
   chat message; it gets `PLANESTEP_RUN`, `PLANESTEP_PREV` and `PLANESTEP_NEXT` in
   its environment), or `none`.

Every step is journaled to `--state` (default `.planestep/`, files mode 0600), and a
lock there stops two runs of the same rollout at once. A held or interrupted run
(Ctrl-C, a lost connection) resumes from the journal; the interrupted member is redone
against its original snapshot. A member that failed a check stays failed until
`--retry-failed`.

**Editing the spec part-way.** Once a run has started a member, `run` and `plan` refuse
any other spec, an edited copy of the same one included: a new run would take the files
already changed for the originals. There are two ways on:

- `planestep run -f SPEC --resume RUN` goes on with that run under the edited spec (say,
  with a wider `allow`). Every member is done again from the first, against the
  originals the run saved, and the report notes the edit. Plain reruns continue from
  there. `plan` takes `--resume` too. Preflight runs again, so restore a member whose
  apiserver is down from its snapshots first.
- If you rolled the members back or finished by hand, move the run's journal
  (`<state>/RUN.json`) to `<state>/archive/`.

A journal that cannot be read blocks as well. Runs on other clusters do not: a journal
records the UID of its cluster's `kube-system` namespace. One without it (from an older
version, or a kubeconfig that cannot read the namespace) blocks every cluster, so give the
other clusters their own `--state` until that run is done. The check covers one state
directory, so always use the same `--state` for a cluster; the default is relative to the
current directory.

A timeout or interrupt stops the apply command's whole process
group, so no stray `ansible-playbook` keeps working on the node.

## Safety properties

- One member per apply, as far as planestep can see: the spec is rejected unless the
  apply command names `{{host}}` or `{{node}}`, and with Ansible each member must
  resolve to one inventory host. A playbook that reaches other hosts by itself (a
  `delegate_to`, a play without the limit) is outside what it can check; the gate
  then catches only the files on the member.
- It never cordons, drains, uncordons or deletes anything. Its writes are your
  `prepare` and `apply` commands, the snapshot copies on each member, and its local
  journal, logs and lock.
- Undeclared change stops the run before the next member, with the original files in
  the snapshot directory. Rollback is copying them back (`cat x.pre > x`, which the
  kubelet picks up for manifests), removing the files that did not exist before (the
  refusal and the report name them; they have no `.pre`), then archiving the run's
  journal and, with `--lease`, [freeing the Lease](#self-service).
- Refuses single-member control planes.
- Reads with `kubectl` and Ansible ad hoc or SSH; no agent on the nodes, nothing
  installed.

## Spec

See [examples/kubespray-audit-policy.yaml](examples/kubespray-audit-policy.yaml) for
a commented Kubespray example and [e2e/spec.yaml](e2e/spec.yaml) for the one the
end-to-end test runs. Fields:

| field | meaning |
|---|---|
| `kube.kubeconfig`, `kube.context` | how to reach the API (through a VIP or LB, not one member) |
| `remote.kind` | `ansible` (inventory the cluster was built with) or `ssh` |
| `remote.ansible.module` | `ansible.builtin.shell` (default) or `ansible.builtin.raw` for hosts without Python |
| `members.nodes` / `members.selector` | the control-plane members; default every node labelled `node-role.kubernetes.io/control-plane` |
| `members.host` | node name to inventory host, e.g. `{{node}}.mgmt` |
| `members.first`, `members.last`, `members.leaseLast` | ordering |
| `prepare` | run once before the first member |
| `apply` | the change for one member; `{{host}}`, `{{node}}`, `{{run}}` are expanded |
| `expect.files[]` | `path`, `change` (unchanged/allowed/required), `allow` (regexps; without it any line may change), `sha256`, `count`. Manifests not listed count as `unchanged` |
| `expect.restart` | static-pod components that must restart, e.g. `kube-apiserver`. They must be running before the apply, so do not list a pod the change adds |
| `hold.mode` | `exit` (default), `prompt`, `command`, `none` |
| `watch.nodes` | `last` (default), `all`, or node names |
| `hooks.event` | gets one JSON object per event on stdin |
| `measure.auditDir`, `measure.manifest` | override where `measure` looks; by default it reads `--audit-log-path` from the apiserver manifest |

## Measure

`planestep measure` counts audit events per member over a window, by user, with
`awk` on the node (logs never leave the host). It finds the log and its rotated
copies, gzipped or not, from the apiserver's `--audit-log-path`, and reads the `--audit-log-max*` flags
to estimate retention: `(maxbackup+1) x maxsize`, capped by `maxage`; a zero
`maxbackup` or `maxsize` means no file limit, so only `maxage` bounds it. If the start
of the window has already rotated out it warns and bases the rates on what is left. A
host or log it cannot read is reported, left out of the total, and makes it exit 1. `--settled` picks the first whole hour after the run finished, which avoids
the burst of a fresh apiserver.

## Tests

```
go test -race ./...   # unit tests, including the engine against a simulated cluster
e2e/run.sh           # three-control-plane kind cluster, real Ansible inventory
e2e/selfservice.sh   # the same cluster, driven by a tenant's ControlPlaneChange requests
```

The end-to-end test builds a kind cluster with audit logging, then: `plan` passes and
restarts nothing; a spec whose apply makes an undeclared change is refused after the
first member with the other two untouched; that member is rolled back from its
snapshot; the real change runs held, held, done in the planned order; every member
has the change and a restarted, Ready apiserver; the report renders and `measure`
reads every member.

The self-service test installs the CRD and RBAC on the same kind setup and acts as
a tenant through a service account that holds only the requester Role: the tenant
can create requests but not write their status or change what they ask for; a pass
while another runner holds the lease does nothing; an unknown change is rejected, a
`notBefore` request is scheduled, an approval-gated one waits; a due request runs on
all three members and every member carries the change; an approved request during
an exclusion is scheduled for its end; a suspended one waits and runs once resumed.

## Self-service

Stage 1 still needs someone to agree a time with the tenant and run the command.
Self-service removes that loop: the tenant asks for a change, from a catalog you
control, by creating a `ControlPlaneChange` in their cluster. `planestep reconcile`,
run from your operator machine, admits each request against a policy file you keep
in git and runs it inside your maintenance windows with the same engine, straight
through, writing progress back to the request.

```
# operator, once per cluster
planestep manifests | kubectl apply -f -          # CRD, namespace, requester and runner Roles
kubectl -n planestep-system create rolebinding tenant --role=planestep-requester --group=<tenant-group>
planestep reconcile -p policy.yaml --state /var/lib/planestep --watch 5m
                                                  # or one pass from cron / a systemd timer

# tenant
kubectl apply -f request.yaml                     # spec.change: audit-policy-v2
kubectl get cpc -n planestep-system
NAME              CHANGE            PHASE       REASON      PROGRESS   SCHEDULED              AGE
audit-policy-v2   audit-policy-v2   Scheduled   Scheduled              2026-12-15T22:00:00Z   3d
```

What each side controls:

| The tenant (request `spec`) | The operator (policy in git) |
|---|---|
| `change`: which catalog entry (immutable) | `changes`: the catalog; each entry is a planestep spec |
| `notBefore`: not before this time | `windows` (weekly, time zone) and `exclusions` (freezes; exclusions win) |
| `approved`: consent to a change the catalog marks `approval: true` (the tenant may set it when creating the request, or later on one the operator proposed) | `notice`: minimum time from request to start |
| `suspend`: hold it; a running rollout stops before its next member | `minWindowLeft`, `memberWindowLeft`: how much window a start and a member need |
| deleting it stops a run before its next member | `enabled`: off by default; nothing runs without it |

A request moves through these phases (`status.phase`, with a `reason` and a
human-readable `message`; each change is also a Kubernetes Event on the request):

| Phase | Reasons |
|---|---|
| `Pending` | `AwaitingApproval`, `Suspended`, `Queued` (one request runs at a time), `Blocked` (an earlier run stopped part-way; see below), `ChangeUnavailable`, `NoWindow` |
| `Scheduled` | `scheduledFor` says when: after the notice period and `notBefore`, in the next window, after any exclusion |
| `Running` | `progress` and `members` update as each member finishes |
| `Held` | `WindowClosed` (resumes next window), `Suspended`, `Unhealthy`, `Interrupted`, `LeaseLost`, `Error`: picked up again by a later pass. `OtherRunner`, `JournalMissing`, `ChangeUnavailable`, `Deleted`: wait for the operator |
| `Succeeded` | every member changed, restarted and healthy |
| `Failed` | `MemberFailed` (gate, apply or restart check; the others untouched), `PreflightFailed` (nothing changed), `SpecChanged` |
| `Rejected` | `UnknownChange`, `SpecChanged` (the catalog entry was edited after admission) |

Safety on top of Stage 1:

- **Tenants pick, never write.** A request names a catalog entry; it cannot carry
  a command, a file or a flag. Only the runner can write `status` (status
  subresource and RBAC).
- **Fail closed.** No policy, `enabled: false`, an unloadable catalog entry or no
  window means nothing runs.
- **The admitted spec is pinned.** A request records the hash of the catalog's spec
  file; if the operator edits that file afterwards, a waiting request is rejected
  and a started one stops. Only the spec file is hashed: keep the playbooks and
  inventory it uses in the same reviewed repository, and change them with the same
  care.
- **One runner per cluster.** A coordination Lease in the namespace, renewed
  throughout a run, keeps two runners from working at once, and a lock on the state
  directory keeps two passes on one machine apart (cron overlapping a long run, say).
  A run resumes only from its own journal: another runner, or another `--state`
  directory, needs that journal directory copied over and `--take-over`; without
  it the request holds as `JournalMissing` rather than starting over. If a pass
  dies holding the Lease, the next pass on the same machine takes it back instead
  of waiting out its duration (the Lease identity carries the host name and process
  ID; give each machine its own `--holder`, as the default does). A manual `planestep run --lease planestep-system/planestep`
  takes the same Lease, so manual and self-service runs exclude each other, and so
  do two manual runs with different state directories. It gives the Lease
  back when the run is done, or stopped before starting a member. A run that stops
  part-way (held, refused, failed, interrupted) keeps it: go on with the same
  `--state` and `--lease`. The Lease lapses 2h after it was last renewed, so do
  not leave a run part-way for longer.
- **Freeing a Lease by hand.** After a crash or a rollback, the Lease stays with the
  old run until it lapses. If you can go on with that run, do: it takes its own
  Lease back at once. If you rolled it back or finished it by hand, check that no
  `planestep` is still working on the cluster, archive the run's journal, then
  `kubectl -n planestep-system delete lease planestep`. The next run creates it
  again.
- **Windows bind every member.** The window and the request (`suspend`, deletion)
  are checked again before each member, not only at the start. A member that has
  started finishes, so size `memberWindowLeft` to your longest member.
- **A run that stopped part-way blocks the queue.** If a run left the control plane
  partly changed and will not resume (its request failed or was deleted), no new
  request starts (`Blocked`) until the operator has checked the cluster and moved
  that run's directory under `<state>/archive/`.

Paths: a catalog entry's `spec` is relative to the policy file; paths inside the
spec (inventory, playbooks) are relative to the directory `reconcile` runs in, as
for `planestep run`. Exclusion times without an offset are UTC.

## Status

Stage 1 (the CLI) and Stage 2 (self-service requests) are done. Possible next steps
are in [docs/DESIGN.md](docs/DESIGN.md#roadmap).

## License

Apache License 2.0; see [LICENSE](LICENSE).
