# Design

## Problem

Teams that run Kubernetes control planes themselves (bare-metal GPU clouds, on-prem
platforms, anyone on kubeadm or Kubespray) regularly need to change control-plane
config on live clusters: audit policies a tenant's security team asks for, apiserver
flags, admission plugins, encryption config. Each change means restarting
kube-apiserver on every control-plane member.

Done by hand, one cluster costs hours of careful work and most of it is the same each
time:

- take a copy of the manifests and config files on the member;
- run the config tool for that member only;
- diff the result and decide whether every changed line is intended (a renderer
  upgrade can sneak in an unrelated flag, a certificate path, a volume);
- confirm the static pod actually restarted (a config-file-only change leaves the
  manifest identical, so the kubelet restarts nothing unless something forces it);
- confirm the API and the other members are healthy;
- tell whoever needs to know, and wait for the go-ahead for the next member;
- order the member that serves the VIP, or that kubelets are pinned to, last;
- afterwards, measure what the change did (audit volume, retention) for the record.

The mistakes are the expensive part: a second operator starting on the same cluster,
a stale fact cache that makes the renderer fail half-way, a diff nobody read.

## Prior art

| Who | How control-plane config changes roll | Gap for self-managed clusters |
|---|---|---|
| kubeadm | [Manual](https://kubernetes.io/docs/tasks/administer-cluster/kubeadm/kubeadm-reconfigure/): edit `ClusterConfiguration`, regenerate manifests per node, "one node at a time"; suggests a custom operator | no tool |
| Kubespray | `cluster.yml`/`upgrade-cluster.yml` re-render; audit changes need `upgrade_cluster_setup=true` ([#9874](https://github.com/kubernetes-sigs/kubespray/issues/9874)); policy-only changes need manual restarts ([#12112](https://github.com/kubernetes-sigs/kubespray/issues/12112)) | no per-member gate, no restart verification |
| Cluster API (KCP) | [rolling update](https://cluster-api.sigs.k8s.io/user/guide/lifecycle/rollout) of control-plane machines; `spec.rollout.after` schedules it | replaces machines; not for hand-built bare-metal control planes |
| Gardener | [maintenance time window](https://gardener.cloud/docs/gardener/shoot/shoot_maintenance/); `confineSpecUpdateRollout` holds spec changes for the window | the platform owns the control plane |
| RKE2-based GPU clouds, e.g. [National Compute](https://docs.nationalcompute.com/kubernetes-versions-and-maintenance/) | notice, window-open and deadline; tenant can "Upgrade now" or "Schedule"; control-plane replicas rolled one at a time with health checks; runs serialized per site | in-platform; not reusable on other stacks |
| [Thalassa Cloud](https://docs.thalassa.cloud/docs/kubernetes/scheduled-upgrades/) | tenant-chosen maintenance window (day, start, duration) | in-platform |
| [CoreWeave CKS](https://docs.coreweave.com/products/cks/clusters/upgrade-kubernetes) | tenant starts the control-plane upgrade (console, API, Terraform) after eligibility checks | in-platform |
| [Nebius](https://docs.nebius.com/kubernetes/maintenance/manage) | tenant labels a node `perform-maintenance=true` or a time, before the provider's deadline | in-platform, node maintenance |
| [Crusoe AutoClusters](https://docs.crusoe.ai/orchestration/cmk/autoclusters/) | `propose` mode: the provider proposes a repair, the tenant approves with a label | in-platform, node repair |
| [Lambda](https://docs.lambda.com/managed-kubernetes/cluster-upgrades/) | upgrade notes, tenant sign-off, a maintenance window scheduled together | by hand |
| [GKE](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/maintenance-windows-and-exclusions), [AKS](https://learn.microsoft.com/en-us/azure/aks/planned-maintenance) | one recurring window plus exclusions (exclusions win); weekly schedules and not-allowed dates | in-platform |

The pattern the platforms converge on is the same: declare the change, roll members
one at a time with a health gate between them, and let the tenant choose (within
limits) when: by starting it themselves (CoreWeave, National Compute's "Upgrade now"),
by picking a time before a deadline (Nebius, National Compute's "Schedule"), or by
approving what the provider proposes (Crusoe's `propose` mode), always inside the
provider's windows and freezes (GKE, AKS). planestep brings the rolling-with-a-gate part to clusters that have no
platform, and leaves the "when" to a hold hook now and to a request object later.

## Choices

- **CLI first, no controller.** The apply step is an existing config tool
  (Kubespray, Ansible, `kubeadm init phase control-plane`, a script) run from an
  operator machine that has the SSH access. A controller would need that access
  inside the cluster it is changing. A later request object can drive this CLI.
- **The gate is a declared diff, not a dry run.** Renderers like Kubespray change more
  than the operator intended in ways a dry run does not show (certificate paths,
  volumes). Diffing the real files after the apply, on the first member, and stopping
  before the second, catches it at the cost of one member.
- **Every manifest is gated, listed or not.** Renderers touch files the operator did not
  think of, and a spec cannot list what nobody thought of. So everything in
  `/etc/kubernetes/manifests` is snapshotted and must stay as it was unless the spec
  says otherwise. A config file elsewhere has to be listed. The journal records which
  files did not exist, because a missing copy could also be a lost original.
- **`--resume` starts over, with the first originals.** An edited spec may change the
  apply as well as the gate, so members done under the old one are redone rather than
  trusted, and the finished run means every member passed the same spec. Only the run's
  ID and its snapshots carry over. Preflight checks `count.before` against the
  snapshots, because the live files already carry the change.
- **Node clock for the restart check.** The pod's `startedAt` comes from the node's
  clock, so the bar it is compared with is node time too: the later of the node
  clock at the first snapshot and the modification time of the last changed file. A
  skewed operator machine cannot fake or hide a restart, and a restart triggered by
  the manifest write before a later policy write does not count as loading the policy.
- **Holds are first-class.** Most real rollouts need a human or another system between
  members (announce the next member, get a go-ahead). `exit` makes that a rerun, so
  an agent or a CI job can drive it; `command` plugs in any approval check.
- **No scheduling writes.** Control-plane static-pod changes do not need a cordon, and
  who returns a node to service is often the tenant's call. planestep never touches
  scheduling.
- **Measure on the node.** Audit logs can be gigabytes a day per member; `awk` on the
  host counts them without moving them.

## Failure handling

| What | Effect |
|---|---|
| preflight problem | nothing changes; exit 2 with every problem listed |
| cluster unhealthy before a member (after 60s of retries) | member stays pending; exit 2; rerun continues once healthy |
| lease moved to a pending member that is not last (on resume) | nothing changes; exit 2 |
| snapshot from another run already on the member | member failed before any apply, and again on `--retry-failed` until the copy is moved aside; exit 1 |
| apply fails | member marked failed; exit 1; journal and apply log kept; any manifest it created is named |
| gate refuses | member marked failed; exit 2; originals in `snapshotDir`; next member untouched |
| no restart after the last config write within `restartTimeout` | member failed; exit 2 |
| unhealthy after the apply | member failed; exit 2 |
| interrupted (SIGINT/SIGTERM, timeout of the whole run) | the apply's process group is stopped; the member stays `running`; exit 1; rerun resumes it against the first snapshot. A crash of planestep itself leaves the same state. |
| failed member, rerun | refused until `--retry-failed`; the retry is checked the same way (gate against the original snapshot, restart after the last write) |
| spec edited while a run is part-way, or another spec run | refused, exit 2, until `--resume RUN` or the journal is archived |
| a journal in the state directory cannot be read | refused, exit 1: it may be a run that is part-way |
| a retried member has lost a copy from before the first apply | member failed before the apply; exit 1; put the original at the path named, or an empty file if there was none, to go on |
| a member left part-way by a version that saved only the listed files | goes on; the unlisted manifests are not checked on that member, and the log says so |
| stopped part-way with `--lease` | the Lease is kept, so other state directories wait until the run is finished, or 2h |
| a second run while one is active | refused by the state-directory lock |

## Self-service (Stage 2)

The request is a namespaced `ControlPlaneChange` (`planestep.dev/v1alpha1`) in the
tenant's own cluster, and the runner is the same CLI on the operator machine,
polling. Choices:

- **A request names a catalog entry, nothing more.** Tenants choose what and when;
  the operator decides what a change is (a reviewed planestep spec in git) and when
  changes may run (windows, exclusions, notice). A request cannot inject a command.
- **Polling passes, not an in-cluster controller.** The apply step needs node access
  the cluster should not hold, so the runner stays where `planestep run` runs. A pass
  is idempotent; run it from cron, a timer or `--watch`.
- **Kubernetes-native status.** Phase, reason, message, `scheduledFor`, progress and
  per-member state on the object, Events for history, printer columns for
  `kubectl get`. Tenants need no access to the operator's tools.
- **Pin what was admitted.** The status records the catalog spec's hash at
  admission; an edit afterwards rejects a waiting request and stops a started one.
- **Re-check before every member.** Window, exclusions, `suspend`, deletion and the
  lease are checked before each member, so a run does not start a member late in
  the window (`memberWindowLeft`) or continue after the tenant pulls it. A member
  that has started is never cut off half-way; a lost lease is the one exception,
  and the interrupted member resumes from the journal.
- **Partial runs need a person.** A run that stops part-way and will not resume
  blocks new requests until the operator archives its journal, the same idea as
  requiring a person to mark a stopped control-plane upgrade checked.
- **The journal is the source of truth for resuming.** A lost final status write
  is rebuilt from a finished journal instead of re-running; a resume without the
  journal is refused instead of re-snapshotting changed members.
- **Propose and approve.** A catalog entry with `approval: true` runs only once
  `spec.approved` is true: the operator can create the request with a `notBefore`
  and the tenant approves it, the Crusoe `propose` pattern. Approval records the
  tenant's consent; a tenant can also give it when creating the request.

## Roadmap

1. **Stage 1 (this repo):** the CLI, its gate and its journal; any apply command
   (Kubespray, Ansible, `kubeadm init phase control-plane`, a script); Ansible and
   SSH remotes; measure and report.
2. **Stage 2 (this repo):** `ControlPlaneChange` requests, a policy file with the
   catalog, windows, exclusions and notice, and `planestep reconcile`.
3. Possible: a notifier that turns request Events into chat or email messages; an
   operator-side "proposals" command that creates approval-gated requests across a
   fleet; `planestep run` taking the cluster Lease by default when the self-service
   namespace exists (today it takes it with `--lease`).
