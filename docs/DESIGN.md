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

The pattern the platforms converge on is the same: declare the change, roll members
one at a time with a health gate between them, and let the tenant choose (within
limits) when. planestep brings the rolling-with-a-gate part to clusters that have no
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
| snapshot from another run already on the member | member failed before any apply; exit 1 |
| apply fails | member marked failed; exit 1; journal and apply log kept |
| gate refuses | member marked failed; exit 2; originals in `snapshotDir`; next member untouched |
| no restart after the last config write within `restartTimeout` | member failed; exit 2 |
| unhealthy after the apply | member failed; exit 2 |
| interrupted (SIGINT/SIGTERM, timeout of the whole run) | the apply's process group is stopped; the member stays `running`; exit 1; rerun resumes it against the first snapshot. A crash of planestep itself leaves the same state. |
| failed member, rerun | refused until `--retry-failed`; the retry is checked the same way (gate against the original snapshot, restart after the last write) |
| a second run while one is active | refused by the state-directory lock |

## Roadmap

1. **Stage 1 (this repo):** the CLI, its gate and its journal; any apply command
   (Kubespray, Ansible, `kubeadm init phase control-plane`, a script); Ansible and
   SSH remotes; measure and report.
2. **Stage 2:** a request object a tenant can create (`ControlPlaneChange`: which
   change, `notBefore`, optional window), admitted against a policy file kept in git,
   executed by planestep with `hold.mode: none` inside an agreed window, status
   written back to the object. Pairs with standing maintenance windows and
   notice-only change classes agreed with each tenant.
3. Possible: change classes (notice-only vs. agreed-time) as data; a notifier that
   posts the per-member messages; per-cluster serialization across operators and
   machines (a Lease in the cluster; today's lock covers one state directory).
