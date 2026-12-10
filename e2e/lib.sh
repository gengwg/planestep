# Shared setup for the end-to-end tests: a three-control-plane kind cluster with
# audit logging, reached through a real Ansible inventory (docker connection).
# Source it from a test script after `set -euo pipefail`.
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT=$PWD
WORK=$ROOT/e2e/.work
CLUSTER=planestep-e2e
IMAGE=${KIND_IMAGE:-kindest/node:v1.37.0}
CP1=$CLUSTER-control-plane CP2=$CLUSTER-control-plane2 CP3=$CLUSTER-control-plane3
KC="kubectl --kubeconfig $WORK/kubeconfig"
PS=$ROOT/bin/planestep
pass() { printf '\033[32mPASS\033[0m %s\n' "$*"; }
die() { printf '\033[31mFAIL\033[0m %s\n' "$*"; exit 1; }
step() { printf '\n== %s\n' "$*"; }
startedAt() { $KC get pod -n kube-system "kube-apiserver-$1" -o jsonpath='{.status.containerStatuses[0].state.running.startedAt}'; }
flag() { docker exec "$1" grep -oE -- "--audit-log-$2=[0-9]+" /etc/kubernetes/manifests/kube-apiserver.yaml | cut -d= -f2; }
rules() { docker exec "$1" grep -cE '^\s*- level:' /etc/kubernetes/audit/policy.yaml; }

# keep_or_delete_on_exit [--keep]
keep_or_delete_on_exit() {
  KEEP=${1:-}
  trap 'if [[ $KEEP != --keep ]]; then kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; fi' EXIT
}

build() {
  step "build"
  go build -o bin/planestep ./cmd/planestep
}

create_cluster() {
  step "cluster"
  rm -rf "$WORK" .planestep
  mkdir -p "$WORK"/cp{1,2,3}
  for n in 1 2 3; do
    cat > "$WORK/cp$n/policy.yaml" <<'EOF'
apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: [RequestReceived]
rules:
  - level: Metadata
    verbs: [create, update, patch, delete]
  - level: None
EOF
  done
  sed -e "s#__WORK__#$WORK#g" -e "s#__IMAGE__#$IMAGE#g" e2e/kind.yaml.tmpl > "$WORK/kind.yaml"
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  kind create cluster --config "$WORK/kind.yaml" --kubeconfig "$WORK/kubeconfig" --wait 5m
  cat > "$WORK/inventory.ini" <<EOF
[kube_control_plane]
$CP1
$CP2
$CP3

[kube_control_plane:vars]
ansible_connection=community.docker.docker
EOF
  $KC get nodes -o wide
}
