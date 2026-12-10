# planestep

Gated, one-member-at-a-time changes to a Kubernetes control plane you run yourself.

`planestep` takes a change to the static-pod control plane (an audit policy, an
apiserver flag, an admission config) and applies it to one control-plane member at a
time. Around each member it takes a snapshot, runs your apply command, compares every
changed line with what you declared, and checks that the components really
restarted and are Ready. Then it holds before the next member. Any change you did not
declare stops the rollout with the originals still on disk.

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
   readable; `count.before` holds on every member; with Ansible, each member's host
   resolves to exactly one inventory host. With `members.leaseLast` set, the lease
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
4. **Snapshot** each gated file to `snapshotDir` on the member (atomic copy). A retry
   or resume keeps the first copy, so the snapshot is always the original; a copy left
   by another run is refused.
5. **Apply**: your command, with `{{host}}`/`{{node}}` naming the one member.
6. **Gate**: diff each file against its snapshot. `unchanged` files must not change;
   `allowed`/`required` files may only change lines matching `allow`; optional
   `sha256` and line `count` checks.
7. **Restart check**: each component in `expect.restart` must be Ready with a start
   time at or after the last write to any changed file (node clock against node
   file times), so a process that started before the final config landed does not
   count. A change that leaves the manifest identical, like a policy-only edit, still
   has to show a fresh process. Then the step 3 health check runs again on all members.
8. **Watch** (watched members): node readiness and the lease holder sampled during
   the apply, so the report shows whether anything flapped. With
   `watch.failOnNotReady`, a node that went NotReady fails the member.
9. **Hold** before the next member: `exit` (stop with code 3; rerun to continue),
   `prompt`, `command` (exit 0 continues; wire it to an approval, a ticket or a
   chat message; it gets `PLANESTEP_RUN`, `PLANESTEP_PREV` and `PLANESTEP_NEXT` in
   its environment), or `none`.

Every step is journaled to `--state` (default `.planestep/`, files mode 0600), and a
lock there stops two runs of the same rollout at once. A held or interrupted run
(Ctrl-C, a lost connection) resumes from the journal; the interrupted member is redone
against its original snapshot. A member that failed a check stays failed until
`--retry-failed`. A timeout or interrupt stops the apply command's whole process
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
  kubelet picks up for manifests).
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
| `expect.files[]` | `path`, `change` (unchanged/allowed/required), `allow` (regexps), `sha256`, `count` |
| `expect.restart` | static-pod components that must restart, e.g. `kube-apiserver` |
| `hold.mode` | `exit` (default), `prompt`, `command`, `none` |
| `watch.nodes` | `last` (default), `all`, or node names |
| `hooks.event` | gets one JSON object per event on stdin |
| `measure.auditDir`, `measure.manifest` | override where `measure` looks; by default it reads `--audit-log-path` from the apiserver manifest |

## Measure

`planestep measure` counts audit events per member over a window, by user, with
`awk` on the node (logs never leave the host). It finds the log and its rotated
copies from the apiserver's `--audit-log-path`, and reads the `--audit-log-max*` flags
to estimate retention: `(maxbackup+1) x maxsize`, capped by `maxage`; a zero
`maxbackup` or `maxsize` means no file limit, so only `maxage` bounds it. `--settled` picks the first whole hour after the run finished, which avoids
the burst of a fresh apiserver.

## Tests

```
go test -race ./...   # unit tests, including the engine against a simulated cluster
e2e/run.sh         # three-control-plane kind cluster, real Ansible inventory
```

The end-to-end test builds a kind cluster with audit logging, then: `plan` passes and
restarts nothing; a spec whose apply makes an undeclared change is refused after the
first member with the other two untouched; that member is rolled back from its
snapshot; the real change runs held, held, done in the planned order; every member
has the change and a restarted, Ready apiserver; the report renders and `measure`
reads every member.

## Status

Stage 1 of a larger plan: a CLI an operator (or an automation) runs. Next is a
request object (a CRD or a queue entry) that a cluster's tenant can create to schedule
a change inside an agreed maintenance window, with planestep as the executor. See
[docs/DESIGN.md](docs/DESIGN.md#roadmap).

## License

Apache License 2.0; see [LICENSE](LICENSE).
