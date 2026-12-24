#!/usr/bin/env bash
# End-to-end test: a three-control-plane kind cluster with audit logging, driven
# through a real Ansible inventory (docker connection), the way planestep drives a
# kubeadm or Kubespray cluster over SSH.
#
#   1. plan               read-only preflight passes
#   2. undeclared change  gate refuses after the first member; the others are untouched
#   3. rollback           another spec is refused while that run is unfinished; restore the
#                         member from its snapshot and archive the journal (the documented
#                         procedure)
#   4. real change        a second concurrent run is refused by the lock; Ctrl-C during the
#                         first apply leaves the member resumable; then held, held, done,
#                         in the planned order
#   5. verify             every member has the change, every apiserver restarted and is Ready
#   6. report, measure    journal renders; audit volume measured on every member
#
# Usage: e2e/run.sh [--keep]   (--keep leaves the cluster up afterwards)
# Needs: docker, kind, kubectl, ansible-playbook (with community.docker), go.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
keep_or_delete_on_exit "${1:-}"
build
create_cluster

declare -A BEFORE
for n in $CP1 $CP2 $CP3; do BEFORE[$n]=$(startedAt "$n"); done

step "1. plan (read-only)"
$PS plan -f e2e/spec.yaml || die "plan should pass"
for n in $CP1 $CP2 $CP3; do [[ $(startedAt "$n") == "${BEFORE[$n]}" ]] || die "plan restarted $n"; done
pass "plan passed and restarted nothing"

step "2. undeclared change is refused after one member"
set +e
$PS run -f e2e/spec-bad.yaml
rc=$?
set -e
[[ $rc == 2 ]] || die "bad spec: want exit 2 (gate), got $rc"
FIRST=$(python3 -c 'import json,glob; j=json.load(open([p for p in glob.glob(".planestep/*.json") if json.load(open(p))["name"].startswith("e2e undeclared")][0])); print(j["members"][0]["node"]); print(j["members"][0]["error"][:200], file=__import__("sys").stderr)')
[[ $(flag "$FIRST" maxsize) == 200 ]] || die "first member should carry the refused change"
for n in $CP1 $CP2 $CP3; do
  [[ $n == "$FIRST" ]] && continue
  [[ $(flag "$n" maxbackup) == 10 && $(flag "$n" maxsize) == 100 && $(rules "$n") == 2 ]] || die "$n was touched after the gate refused"
done
set +e
$PS run -f e2e/spec-bad.yaml >/dev/null 2>&1
rc=$?
set -e
[[ $rc == 2 ]] || die "rerun of the failed spec must refuse without --retry-failed, got $rc"
pass "gate refused on $FIRST; the other two members are untouched; rerun refuses"

step "3. roll back $FIRST from its snapshot"
set +e
$PS run -f e2e/spec.yaml > "$WORK/blocked.log" 2>&1
rc=$?
set -e
[[ $rc == 2 ]] && grep -q "is unfinished" "$WORK/blocked.log" || die "another spec must be refused while a run is unfinished (rc $rc): $(tail -5 "$WORK/blocked.log")"
docker exec "$FIRST" sh -c '
  set -e; D=/root/planestep-bad
  cat $D/etc_kubernetes_audit_policy.yaml.pre > /etc/kubernetes/audit/policy.yaml
  cat $D/etc_kubernetes_manifests_kube-apiserver.yaml.pre > /etc/kubernetes/manifests/kube-apiserver.yaml'
for i in $(seq 1 60); do
  if [[ $(flag "$FIRST" maxsize) == 100 ]] && $KC get --raw /readyz >/dev/null 2>&1 &&
     [[ $($KC get pod -n kube-system "kube-apiserver-$FIRST" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null) == true ]]; then
    break
  fi
  sleep 5
done
[[ $(flag "$FIRST" maxbackup) == 10 && $(rules "$FIRST") == 2 ]] || die "rollback did not restore $FIRST"
mkdir -p .planestep/archive
mv .planestep/*.json .planestep/archive/
sleep 20 # let the restored apiserver settle before the real run's preflight
pass "$FIRST restored from /root/planestep-bad"

step "4. the real change, held between members"
for n in $CP1 $CP2 $CP3; do BEFORE[$n]=$(startedAt "$n"); done
touch "$WORK/mark"
$PS run -f e2e/spec.yaml > "$WORK/interrupted.log" 2>&1 &
BG=$!
applying() { [[ -n $(find .planestep -name "*-$CLUSTER-*.log" -newer "$WORK/mark" 2>/dev/null) ]]; }
for i in $(seq 1 120); do applying && break; sleep 0.5; done
applying || die "first member's apply never started"
set +e
$PS run -f e2e/spec.yaml > "$WORK/second.log" 2>&1
rc=$?
set -e
[[ $rc == 1 ]] && grep -q "another planestep run" "$WORK/second.log" || die "a concurrent run must be refused by the lock (rc $rc): $(cat "$WORK/second.log")"
pass "a second run while one is active is refused"
kill -INT "$BG"
set +e
wait "$BG"
rc=$?
set -e
[[ $rc == 1 ]] || die "interrupted run: want exit 1, got $rc: $(tail -5 "$WORK/interrupted.log")"
grep -q "interrupted" "$WORK/interrupted.log" || die "no interrupt message: $(tail -5 "$WORK/interrupted.log")"
STATE=$($PS report -f e2e/spec.yaml --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["members"][0]["state"])')
[[ $STATE == running ]] || die "interrupted member should stay running, is $STATE"
pass "Ctrl-C during the first member left it running (resumable), not failed"
codes=()
for i in 1 2 3; do
  set +e
  $PS run -f e2e/spec.yaml
  codes+=($?)
  set -e
done
[[ "${codes[*]}" == "3 3 0" ]] || die "want exit codes 3 3 0 (held, held, done), got ${codes[*]}"
pass "held, held, done"

step "5. verify every member"
ORDER=$($PS report -f e2e/spec.yaml --json | python3 -c 'import json,sys; print(" ".join(m["node"] for m in json.load(sys.stdin)["members"]))')
[[ ${ORDER##* } == "$CP1" ]] || die "order $ORDER: $CP1 (members.last) must be last"
for n in $CP1 $CP2 $CP3; do
  [[ $(flag "$n" maxbackup) == 20 ]] || die "$n maxbackup is $(flag "$n" maxbackup)"
  [[ $(flag "$n" maxsize) == 100 ]] || die "$n maxsize changed"
  [[ $(rules "$n") == 3 ]] || die "$n policy rules $(rules "$n")"
  [[ $(startedAt "$n") > ${BEFORE[$n]} ]] || die "$n apiserver did not restart"
done
$KC get --raw /readyz >/dev/null || die "API not ready"
grep -q '"event":"done"' "$WORK/events.jsonl" || die "no done event"
[[ $(grep -c '"event":"held"' "$WORK/events.jsonl") == 2 ]] || die "want 2 held events"
pass "order $ORDER; maxbackup 20 and 3 rules everywhere; every apiserver restarted; API ready; events emitted"

step "6. report and measure"
$PS report -f e2e/spec.yaml | tee "$WORK/report.md"
grep -q '| 3 | '"$CP1"' | done |' "$WORK/report.md" || die "report"
FROM=$(date -u -d '-15 minutes' +%Y-%m-%dT%H:%M:%SZ) TO=$(date -u +%Y-%m-%dT%H:%M:%SZ)
$PS measure -f e2e/spec.yaml --from "$FROM" --to "$TO" | tee "$WORK/measure.md"
$PS measure -f e2e/spec.yaml --from "$FROM" --to "$TO" --json > "$WORK/measure.json"
python3 - "$WORK/measure.json" <<'EOF'
import json, sys
r = json.load(open(sys.argv[1]))
assert len(r["members"]) == 3, r
for m in r["members"]:
    assert not m.get("error"), m
    assert m["events"] > 0 and m["bytes"] > 0, m
    assert m["maxBackup"] == 20 and m["maxSizeMB"] == 100, m
print("measured", sum(m["events"] for m in r["members"]), "events on 3 members")
EOF
pass "report rendered; audit volume measured on all three members"

printf '\n\033[32mE2E PASSED\033[0m\n'
