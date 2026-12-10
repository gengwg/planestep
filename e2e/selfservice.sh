#!/usr/bin/env bash
# End-to-end test of self-service on a three-control-plane kind cluster. The
# tenant is a service account with only the planestep-requester Role, acting
# through impersonation; the operator runs `planestep reconcile` passes.
#
#   1. install     CRD and RBAC from `planestep manifests`; the tenant may create
#                  requests but not write their status or change what they ask for
#   2. lease       a pass while another runner holds the lease does nothing
#   3. admission   unknown change rejected; notBefore scheduled; approval awaited;
#                  a due request runs on all three members and succeeds
#   4. exclusion   an approved request during an exclusion is scheduled for its end
#   5. suspend     a suspended request waits; unsuspended, it runs and succeeds
#   6. manual run  `planestep run --lease` refuses while a runner holds the lease,
#                  and leaves it free when it exits
#
# Usage: e2e/selfservice.sh [--keep]
set -euo pipefail
source "$(dirname "$0")/lib.sh"
keep_or_delete_on_exit "${1:-}"
build
create_cluster

NS=planestep-system
SA=system:serviceaccount:$NS:tenant
TENANT="$KC --as=$SA -n $NS"
POLICY=e2e/selfservice/policy.yaml
reconcile() { $PS reconcile --state .planestep --holder e2e-runner "$@"; }
field() { $KC -n $NS get cpc "$1" -o jsonpath="{.status.$2}"; }
request() { # request NAME CHANGE [extra spec lines]
  $TENANT apply -f - <<EOF
apiVersion: planestep.dev/v1alpha1
kind: ControlPlaneChange
metadata: {name: $1, namespace: $NS}
spec:
  change: $2
${3:-}
EOF
}

step "1. install CRD and RBAC; tenant permissions"
$PS manifests | $KC apply -f -
$KC wait --for=condition=Established crd/controlplanechanges.planestep.dev --timeout=60s
$KC -n $NS create serviceaccount tenant
$KC -n $NS create rolebinding tenant --role=planestep-requester --serviceaccount=$NS:tenant
[[ $($TENANT auth can-i create controlplanechanges.planestep.dev) == yes ]] || die "tenant cannot create requests"
[[ $($TENANT auth can-i patch controlplanechanges.planestep.dev --subresource=status) == no ]] || die "tenant can write status"
[[ $($TENANT auth can-i create leases.coordination.k8s.io) == no ]] || die "tenant can take the lease"
pass "tenant may create requests, not write status or take the lease"

step "2. a pass while another runner holds the lease does nothing"
request now audit-v2
NOW=$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)
$KC -n $NS apply -f - <<EOF
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: planestep, namespace: $NS}
spec: {holderIdentity: other-runner, leaseDurationSeconds: 3600, renewTime: "$NOW", acquireTime: "$NOW"}
EOF
reconcile -p $POLICY | tee "$WORK/lease.log"
grep -q "lease held by other-runner" "$WORK/lease.log" || die "pass did not report the held lease"
[[ -z $(field now phase) ]] || die "a pass without the lease wrote status"
$KC -n $NS delete lease planestep
pass "lease held elsewhere: nothing written, nothing run"

step "3. admission, then the due request runs"
request typo audit-v3
LATER=$(date -u -d '+2 days' +%Y-%m-%dT%H:%M:%SZ)
request later audit-v2 "  notBefore: \"$LATER\""
request approve-me maxbackup-30
if $TENANT patch cpc typo --type=merge -p '{"spec":{"change":"audit-v2"}}' 2>"$WORK/immutable.err"; then
  die "a request's change must be immutable"
fi
grep -q "immutable" "$WORK/immutable.err" || die "unexpected error: $(cat "$WORK/immutable.err")"
if $TENANT patch cpc now --subresource=status --type=merge -p '{"status":{"phase":"Succeeded"}}' 2>/dev/null; then
  die "tenant wrote status"
fi
declare -A BEFORE
for n in $CP1 $CP2 $CP3; do BEFORE[$n]=$(startedAt "$n"); done
reconcile -p $POLICY | tee "$WORK/pass3.log"
$KC -n $NS get cpc
[[ $(field typo phase)/$(field typo reason) == Rejected/UnknownChange ]] || die "typo: $(field typo phase)/$(field typo reason)"
[[ $(field later phase) == Scheduled && $(field later scheduledFor) == "$LATER" ]] || die "later: $(field later phase) $(field later scheduledFor)"
[[ $(field approve-me reason) == AwaitingApproval ]] || die "approve-me: $(field approve-me reason)"
[[ $(field now phase) == Succeeded && $(field now progress) == 3/3 ]] || die "now: $(field now phase) $(field now progress) $(field now message)"
for n in $CP1 $CP2 $CP3; do
  [[ $(flag "$n" maxbackup) == 20 && $(rules "$n") == 3 ]] || die "$n does not carry the change"
  [[ $(startedAt "$n") > ${BEFORE[$n]} ]] || die "$n apiserver did not restart"
done
[[ $($KC -n $NS get cpc now -o jsonpath='{.status.members[*].state}') == "done done done" ]] || die "member status"
$KC -n $NS get events --field-selector involvedObject.name=now -o jsonpath='{.items[*].reason}' | grep -q Succeeded || die "no Succeeded event on the request"
[[ -z $($KC -n $NS get lease planestep -o jsonpath='{.spec.holderIdentity}') ]] || die "lease not released"
pass "typo rejected; later scheduled for $LATER; approval awaited; now ran 3/3 and every member carries the change"

step "4. an approved request during an exclusion waits for its end"
$TENANT patch cpc approve-me --type=merge -p '{"spec":{"approved":true}}'
FROM=$(date -u -d '-1 hour' +%Y-%m-%dT%H:%M:%SZ) TO=$(date -u -d '+2 hours' +%Y-%m-%dT%H:%M:%SZ)
{ cat $POLICY; printf 'exclusions:\n  - {from: %s, to: %s, reason: e2e freeze}\n' "$FROM" "$TO"; } |
  sed 's#spec: \(.*\.yaml\)#spec: '"$ROOT"'/e2e/selfservice/\1#' > "$WORK/policy-frozen.yaml"
reconcile -p "$WORK/policy-frozen.yaml"
[[ $(field approve-me phase) == Scheduled && $(field approve-me scheduledFor) == "$TO" ]] || die "approve-me: $(field approve-me phase) $(field approve-me scheduledFor)"
field approve-me message | grep -q "e2e freeze" || die "message does not name the exclusion: $(field approve-me message)"
for n in $CP1 $CP2 $CP3; do [[ $(flag "$n" maxbackup) == 20 ]] || die "$n changed during the exclusion"; done
pass "approved request scheduled for the end of the exclusion ($TO); nothing changed"

step "5. suspend, then resume"
$TENANT patch cpc approve-me --type=merge -p '{"spec":{"suspend":true}}'
reconcile -p $POLICY
[[ $(field approve-me reason) == Suspended ]] || die "approve-me: $(field approve-me reason)"
$TENANT patch cpc approve-me --type=merge -p '{"spec":{"suspend":false}}'
reconcile -p $POLICY | tee "$WORK/pass5.log"
[[ $(field approve-me phase) == Succeeded && $(field approve-me progress) == 3/3 ]] || die "approve-me: $(field approve-me phase) $(field approve-me message)"
[[ -z $(field approve-me scheduledFor) ]] || die "a finished request still shows scheduledFor $(field approve-me scheduledFor)"
for n in $CP1 $CP2 $CP3; do [[ $(flag "$n" maxbackup) == 30 ]] || die "$n maxbackup $(flag "$n" maxbackup)"; done
[[ $(field later phase) == Scheduled ]] || die "later must still be scheduled"
$KC -n $NS get cpc
pass "suspended request waited, then ran 3/3 once resumed"

step "6. a manual run shares the lease"
NOW=$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)
$KC -n $NS apply -f - <<EOF
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: planestep, namespace: $NS}
spec: {holderIdentity: other-runner, leaseDurationSeconds: 3600, renewTime: "$NOW", acquireTime: "$NOW"}
EOF
set +e
$PS run -f e2e/spec.yaml --state .planestep-manual --lease $NS/planestep > "$WORK/manual.log" 2>&1
rc=$?
set -e
[[ $rc == 2 ]] && grep -q "lease held by other-runner" "$WORK/manual.log" || die "manual run with the lease held: rc $rc: $(cat "$WORK/manual.log")"
$KC -n $NS delete lease planestep
set +e
$PS run -f e2e/spec.yaml --state .planestep-manual --lease $NS/planestep > "$WORK/manual2.log" 2>&1
rc=$?
set -e
# The members already carry later changes, so preflight refuses (exit 2) after taking the lease.
[[ $rc == 2 ]] || die "manual run: rc $rc: $(tail -5 "$WORK/manual2.log")"
[[ -z $($KC -n $NS get lease planestep -o jsonpath='{.spec.holderIdentity}') ]] || die "manual run left the lease held"
pass "manual run refused while the lease was held, and released it after running"

printf '\n\033[32mSELF-SERVICE E2E PASSED\033[0m\n'
