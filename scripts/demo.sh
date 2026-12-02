#!/usr/bin/env bash
#
# Guided API demo for the Kubernetes stateful-Pod disk-provisioning drill.
#
# It drives the REAL HTTP API and the /control plane to show how local
# disk-create / disk-delete results are controlled, and walks through the
# headline scenario:
#
#   1. Submit a Pod that may run in az-a or az-b with a 10 GiB PVC.
#   2. The first create (az-a) is left pending past the wait timeout ->
#      az-a capacity stays occupied and the drill fails over to az-b.
#   3. Resolve the NEW az-b create as "created" -> the drill binds that
#      volume and returns the volume id + deployment zone.
#   4. Resolve the OLD az-a create as "created" (late build) -> the server
#      automatically deletes the orphan volume; resolve the delete result
#      as "deleted" -> only then is az-a capacity returned.
#   5. A second act shows delete failure -> automatic retry -> delete success.
#
# Requirements: curl + python3 (for JSON extraction). jq is used for pretty
# printing when available.
#
# Usage:
#   docker compose up --build          # in another terminal, or use the running API
#   bash scripts/demo.sh
#   BASE_URL=http://127.0.0.1:8000 bash scripts/demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

GREEN='\033[1;32m'; CYAN='\033[1;36m'; YELLOW='\033[1;33m'; BOLD='\033[1m'; OFF='\033[0m'

say()  { printf '\n%b▶ %s%b\n' "$CYAN$BOLD" "$*" "$OFF"; }
ok()   { printf '%b✔ %s%b\n' "$GREEN" "$*" "$OFF"; }
note() { printf '%b%s%b\n' "$YELLOW" "$*" "$OFF"; }

jp() { python3 "$HERE/jsonpath.py" "$1" "$2"; }
pretty() { if command -v jq >/dev/null 2>&1; then jq -C .; else python3 -m json.tool; fi; }

api() { # method path [json-body]
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -sS --max-time 20 -X "$method" "$BASE_URL$path" \
      -H 'Content-Type: application/json' -d "$body"
  else
    curl -sS --max-time 20 -X "$method" "$BASE_URL$path"
  fi
}

wait_health() {
  say "Waiting for API at $BASE_URL (docker compose publishes 8000)..."
  for _ in $(seq 1 60); do
    if curl -sS --max-time 2 "$BASE_URL/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "API not reachable at $BASE_URL" >&2
  exit 1
}

wait_drill_status() { # did expected_status [timeout_s]
  local did="$1" expected="$2" timeout_s="${3:-15}" i
  for i in $(seq 1 $((timeout_s * 4))); do
    api GET "/api/v1/drills/$did" > "$TMP_DIR/drill.json"
    local st
    st="$(jp "$TMP_DIR/drill.json" drill.status)"
    if [ "$st" = "$expected" ]; then return 0; fi
    sleep 0.25
  done
  echo "timed out waiting for drill $did status=$expected" >&2
  cat "$TMP_DIR/drill.json" >&2 || true
  return 1
}

zone_held() { # zone-index
  api GET /api/v1/zones > "$TMP_DIR/zones.json"
  jp "$TMP_DIR/zones.json" "zones[$1].held_gib"
}

wait_path_value() { # did path [timeout_s]  -> prints value
  local did="$1" path="$2" timeout_s="${3:-10}" i val
  for i in $(seq 1 $((timeout_s * 20))); do
    api GET "/api/v1/drills/$did" > "$TMP_DIR/drill.json"
    val="$(jp "$TMP_DIR/drill.json" "$path" 2>/dev/null || true)"
    if [ -n "$val" ] && [ "$val" != "[]" ] && [ "$val" != "None" ]; then
      printf '%s' "$val"; return 0
    fi
    sleep 0.05
  done
  echo "timed out waiting for $path on drill $did" >&2
  return 1
}

wait_health

# ---------------------------------------------------------------- Act 0
say "Act 0 — reset simulation state and inspect the two capped AZs"
api POST /control/reset | pretty
api GET /api/v1/zones | pretty
note "Each AZ has a capacity cap (compose sets 20 GiB each). Held capacity is"
note "incremented at submission and released only per the cleanup rules."

# ---------------------------------------------------------------- Act 1
say "Act 1 — submit the Pod drill: zones [az-a, az-b], PVC 10 GiB, wait timeout 5s"
SUBMIT_BODY='{"name":"demo-late-switch","zones":["az-a","az-b"],"size_gib":10,"create_timeout_seconds":5}'
echo "+ curl -s -X POST $BASE_URL/api/v1/drills -H 'Content-Type: application/json' -d '$SUBMIT_BODY'"
api POST /api/v1/drills "$SUBMIT_BODY" > "$TMP_DIR/submit.json"
pretty < "$TMP_DIR/submit.json"
DID="$(jp "$TMP_DIR/submit.json" drill.drill_id)"
OPA="$(jp "$TMP_DIR/submit.json" drill.attempts[0].create_op_id)"
ok "drill=$DID  first create operation=$OPA in az-a"
note "The POST returns immediately; the background supervisor waits on the"
note "cloud create operation with a 5s timeout. Capacity is reserved NOW."

say "Act 1.2 — capacity ledger immediately after submission"
api GET /api/v1/zones | pretty
ok "az-a held=$(zone_held 0) GiB (reserved while create is still pending); az-b held=$(zone_held 1) GiB"

say "Act 1.3 — leave create op $OPA unresolved past the 5s timeout; wait for failover to az-b"
N=1
for _ in $(seq 1 40); do
  api GET "/api/v1/drills/$DID" > "$TMP_DIR/fail.json"
  N="$(python3 -c 'import json;print(len(json.load(open("'$TMP_DIR'/fail.json"))["drill"]["attempts"]))')"
  [ "$N" = "2" ] && break
  sleep 0.25
done
if [ "$N" != "2" ]; then echo "failover did not happen" >&2; exit 1; fi
pretty < "$TMP_DIR/fail.json"
OPB="$(jp "$TMP_DIR/fail.json" drill.attempts[1].create_op_id)"
ok "failover attempt created in az-b: create_op=$OPB"
note "The old az-a reservation (10 GiB) is STILL held: the old create result"
note "is unknown and a late volume may still appear."

say "Act 1.4 — CONTROL the NEW az-b create result -> {\"outcome\":\"created\"}"
echo "+ curl -s -X POST $BASE_URL/control/create-ops/$OPB/resolve -d '{\"outcome\":\"created\"}'"
api POST "/control/create-ops/$OPB/resolve" '{"outcome":"created"}' | pretty
wait_drill_status "$DID" bound 10
api GET "/api/v1/drills/$DID" > "$TMP_DIR/bound.json"
echo "+ GET /api/v1/drills/$DID  (bound result)"
python3 - "$TMP_DIR/bound.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1]))["drill"]
print(f"  => status={d['status']}  volume={d['bound_volume_id']}  deployment_zone={d['bound_zone']}")
PY
ok "Drill bound ONLY to the new attempt's volume in az-b"

say "Act 1.5 — ledger while the old az-a result is still unknown"
api GET /api/v1/zones | pretty
ok "az-a held=$(zone_held 0) GiB (old reservation not released); az-b held=$(zone_held 1) GiB (bound PVC)"

say "Act 1.6 — CONTROL the OLD az-a create result -> created, but LATE"
echo "+ curl -s -X POST $BASE_URL/control/create-ops/$OPA/resolve -d '{\"outcome\":\"created\"}'"
api POST "/control/create-ops/$OPA/resolve" '{"outcome":"created"}' > "$TMP_DIR/late.json"
pretty < "$TMP_DIR/late.json"
VOL_OLD="$(jp "$TMP_DIR/late.json" volume.volume_id)"
ok "Old attempt late-built volume=$VOL_OLD in az-a — it must be deleted"

say "Act 1.7 — the watchdog auto-starts deletion of the orphan volume; read its delete op"
DOPA="$(wait_path_value "$DID" 'drill.attempts[0].delete_op_ids[-1]' 10)"
ok "auto delete operation=$DOPA"
api GET "/api/v1/drills/$DID" | pretty

say "Act 1.8 — CONTROL the late volume's delete result -> {\"outcome\":\"deleted\"}"
echo "+ curl -s -X POST $BASE_URL/control/delete-ops/$DOPA/resolve -d '{\"outcome\":\"deleted\"}'"
api POST "/control/delete-ops/$DOPA/resolve" '{"outcome":"deleted"}' | pretty

# Wait for the old attempt to be cleaned and az-a capacity returned.
for _ in $(seq 1 40); do
  api GET "/api/v1/drills/$DID" > "$TMP_DIR/clean.json"
  ST="$(jp "$TMP_DIR/clean.json" drill.attempts[0].state)"
  [ "$ST" = "cleaned" ] && break
  sleep 0.25
done
ok "old az-a attempt state=cleaned"
say "Act 1.9 — final ledgers: az-a capacity returned, az-b bound occupancy kept"
api GET /api/v1/zones | pretty
A_HELD="$(zone_held 0)"; B_HELD="$(zone_held 1)"
[ "$A_HELD" = "0" ] && ok "az-a held=0 GiB — capacity returned only after delete confirmed" || { echo "az-a held=$A_HELD expected 0" >&2; exit 1; }
[ "$B_HELD" = "10" ] && ok "az-b held=10 GiB — the bound new volume keeps its reservation" || { echo "az-b held=$B_HELD expected 10" >&2; exit 1; }
api GET /api/v1/volumes | pretty

# ---------------------------------------------------------------- Act 2
say "Act 2 — CONTROL a delete FAILURE then its retry SUCCESS (same-zone intake continues)"
SUBMIT_BODY2='{"name":"demo-delete-retry","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}'
api POST /api/v1/drills "$SUBMIT_BODY2" > "$TMP_DIR/d2.json"
DID2="$(jp "$TMP_DIR/d2.json" drill.drill_id)"
OP2="$(jp "$TMP_DIR/d2.json" drill.attempts[0].create_op_id)"
api POST "/control/create-ops/$OP2/resolve" '{"outcome":"created"}' >/dev/null
wait_drill_status "$DID2" bound 10
api DELETE "/api/v1/drills/$DID2" > "$TMP_DIR/del.json"
DOP1="$(jp "$TMP_DIR/del.json" drill.attempts[0].delete_op_ids[-1])"
ok "bound drill $DID2 deleted; first delete op=$DOP1 (capacity still held)"
note "While deletion is pending, another application to az-a is still accepted"
note "as long as free capacity remains (see Phase 3 of scripts/selftest.py)."

say "Act 2.1 — resolve delete op $DOP1 as FAILED"
api POST "/control/delete-ops/$DOP1/resolve" '{"outcome":"failed","error":"simulated cloud DeleteVolume 500"}' | pretty
note "The watcher records the failure and retries after DELETE_RETRY_DELAY_SECONDS."
# Wait for the retry to append a NEW delete operation (the old failed op stays
# in delete_op_ids, so poll the last id until it differs from DOP1).
DOP2=""
for _ in $(seq 1 100); do
  api GET "/api/v1/drills/$DID2" > "$TMP_DIR/d2poll.json"
  CUR="$(jp "$TMP_DIR/d2poll.json" drill.attempts[0].delete_op_ids[-1] 2>/dev/null || true)"
  if [ -n "$CUR" ] && [ "$CUR" != "$DOP1" ]; then DOP2="$CUR"; break; fi
  sleep 0.1
done
[ -n "$DOP2" ] && ok "retry created a NEW delete op=$DOP2" || { echo "retry op missing" >&2; exit 1; }

say "Act 2.2 — resolve the retry delete as DELETED"
api POST "/control/delete-ops/$DOP2/resolve" '{"outcome":"deleted"}' | pretty
wait_drill_status "$DID2" deleted 10
A_HELD2="$(zone_held 0)"
[ "$A_HELD2" = "0" ] && ok "drill deleted and az-a capacity fully returned (held=0)" || { echo "az-a held=$A_HELD2 expected 0" >&2; exit 1; }

# ---------------------------------------------------------------- Act 3
say "Act 3 — 容量归还事件接续：删卷重试成功后小 PVC 接续、大 PVC 继续等"
note "本幕独立演示事件驱动接续，先重置前两幕的演练与台账（后台任务一并取消）。"
api POST /control/reset >/dev/null
note "等待中的演练不再定时选区；只有容量归还（建盘确认失败 / 删卷确认成功）才会"
note "唤醒它们，而且只唤醒“该归还区在可运行区列表中、此前没试过、余量放得下 PVC”的演练。"
note "compose 每区 20 GiB：az-a 先用 holder(10)+anchor(10) 占满；az-b 作为等待演练的入口区。"

# 3.1 占满 az-a：holder 随后删除（先失败再重试成功，只归还 10 GiB），anchor 保留。
api POST /api/v1/drills '{"name":"demo-event-holder","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' > "$TMP_DIR/holder.json"
HOLDER="$(jp "$TMP_DIR/holder.json" drill.drill_id)"
HOP="$(jp "$TMP_DIR/holder.json" drill.attempts[0].create_op_id)"
api POST "/control/create-ops/$HOP/resolve" '{"outcome":"created"}' >/dev/null
wait_drill_status "$HOLDER" bound 10

api POST /api/v1/drills '{"name":"demo-event-anchor","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' > "$TMP_DIR/anchor.json"
ANCHOR="$(jp "$TMP_DIR/anchor.json" drill.drill_id)"
AOP="$(jp "$TMP_DIR/anchor.json" drill.attempts[0].create_op_id)"
api POST "/control/create-ops/$AOP/resolve" '{"outcome":"created"}' >/dev/null
wait_drill_status "$ANCHOR" bound 10
api GET /api/v1/zones | pretty
ok "az-a held=$(zone_held 0) GiB — 已被 holder+anchor 占满 20 GiB"

# 3.2 两个等待演练从 az-b 入场，建盘确认失败后停在 waiting_capacity，等 az-a。
api POST /api/v1/drills '{"name":"demo-small-pvc","zones":["az-b","az-a"],"size_gib":8,"create_timeout_seconds":30}' > "$TMP_DIR/small.json"
SMALL="$(jp "$TMP_DIR/small.json" drill.drill_id)"
SOP="$(jp "$TMP_DIR/small.json" drill.attempts[0].create_op_id)"
api POST "/control/create-ops/$SOP/resolve" '{"outcome":"failed","error":"simulated create failure"}' >/dev/null
wait_drill_status "$SMALL" waiting_capacity 10
ok "小 PVC(8GiB) 建盘失败后进入 waiting_capacity，等待 az-a 容量归还"

api POST /api/v1/drills '{"name":"demo-big-pvc","zones":["az-b","az-a"],"size_gib":15,"create_timeout_seconds":30}' > "$TMP_DIR/big.json"
BIG="$(jp "$TMP_DIR/big.json" drill.drill_id)"
BOP="$(jp "$TMP_DIR/big.json" drill.attempts[0].create_op_id)"
api POST "/control/create-ops/$BOP/resolve" '{"outcome":"failed","error":"simulated create failure"}' >/dev/null
wait_drill_status "$BIG" waiting_capacity 10
ok "大 PVC(15GiB) 同样 waiting_capacity；az-b 已释放，az-a 仍满（15 > 10 余量也放不下）"

# 3.3 删除 holder：第一次删卷失败（容量不归还，谁都不唤醒），重试成功才归还 10 GiB。
api DELETE "/api/v1/drills/$HOLDER" > "$TMP_DIR/hdel.json"
DOP3="$(jp "$TMP_DIR/hdel.json" drill.attempts[0].delete_op_ids[-1])"
api POST "/control/delete-ops/$DOP3/resolve" '{"outcome":"failed","error":"simulated DeleteVolume 500"}' >/dev/null
note "首次删卷失败：等待重试，az-a 仍占 20 GiB，两个等待演练都不会被唤醒。"
sleep 1
api GET "/api/v1/drills/$SMALL" > "$TMP_DIR/small-poll.json"
api GET "/api/v1/drills/$BIG" > "$TMP_DIR/big-poll.json"
[ "$(jp "$TMP_DIR/small-poll.json" drill.status)" = "waiting_capacity" ] \
  && ok "删卷失败重试期间小 PVC 仍在等待（容量仍占用）"
[ "$(jp "$TMP_DIR/big-poll.json" drill.status)" = "waiting_capacity" ] \
  && ok "删卷失败重试期间大 PVC 仍在等待（容量仍占用）"

DOP4=""
for _ in $(seq 1 100); do
  api GET "/api/v1/drills/$HOLDER" > "$TMP_DIR/holder-poll.json"
  CUR="$(jp "$TMP_DIR/holder-poll.json" drill.attempts[0].delete_op_ids[-1] 2>/dev/null || true)"
  if [ -n "$CUR" ] && [ "$CUR" != "$DOP3" ]; then DOP4="$CUR"; break; fi
  sleep 0.1
done
[ -n "$DOP4" ] && ok "删卷重试产生新 delete op=$DOP4（旧失败 op 保留审计）" || { echo "retry op missing" >&2; exit 1; }
api POST "/control/delete-ops/$DOP4/resolve" '{"outcome":"deleted"}' >/dev/null
wait_drill_status "$HOLDER" deleted 10

# 3.4 归还 10 GiB：小 PVC(8) 放得下 -> 立即在 az-a 接续；大 PVC(15) 放不下 -> 继续等。
for _ in $(seq 1 100); do
  api GET "/api/v1/drills/$SMALL" > "$TMP_DIR/small-poll.json"
  ST="$(jp "$TMP_DIR/small-poll.json" drill.status)"
  [ "$ST" != "waiting_capacity" ] && break
  sleep 0.05
done
api GET "/api/v1/drills/$SMALL" | pretty
ok "小 PVC 被容量归还事件唤醒，在 az-a 发起新 attempt（reason=capacity_freed）"
sleep 1
api GET "/api/v1/drills/$BIG" > "$TMP_DIR/big-poll.json"
BIG_ST="$(jp "$TMP_DIR/big-poll.json" drill.status)"
[ "$BIG_ST" = "waiting_capacity" ] && ok "大 PVC 继续等待：归还后 az-a 余量 10 GiB 放不下 15 GiB PVC" \
  || { echo "big drill unexpectedly $BIG_ST" >&2; exit 1; }
api GET /api/v1/zones | pretty
ok "az-a held=$(zone_held 0) GiB = anchor 10 + 小 PVC 预留 8（未超配）"

# 3.5 再删除 anchor 归还 10 GiB，累计余量终于满足大 PVC -> 大 PVC 接续。
api DELETE "/api/v1/drills/$ANCHOR" > "$TMP_DIR/adel.json"
DOP5="$(jp "$TMP_DIR/adel.json" drill.attempts[0].delete_op_ids[-1])"
api POST "/control/delete-ops/$DOP5/resolve" '{"outcome":"deleted"}' >/dev/null
wait_drill_status "$ANCHOR" deleted 10
for _ in $(seq 1 100); do
  api GET "/api/v1/drills/$BIG" > "$TMP_DIR/big-poll.json"
  ST="$(jp "$TMP_DIR/big-poll.json" drill.status)"
  [ "$ST" != "waiting_capacity" ] && break
  sleep 0.05
done
api GET "/api/v1/drills/$BIG" | pretty
ok "大 PVC 在累计容量足够后也被唤醒并在 az-a 接续（单次归还可接续多笔，见 selftest Phase 8）"
api GET /api/v1/zones | pretty

say "Demo complete. Try these knobs yourself:"
cat <<'EOF'
  # Make the NEXT create auto-succeed after 0.2s (no manual resolve needed):
  curl -X PUT http://127.0.0.1:8000/control/policy -H 'Content-Type: application/json' \
    -d '{"create_mode":"success","create_delay_seconds":0.2,"delete_mode":"success","delete_delay_seconds":0.1}'

  # One-call scripted late-switch scenario (server drives the whole timing):
  curl -X POST http://127.0.0.1:8000/control/scenarios/late-switch \
    -H 'Content-Type: application/json' \
    -d '{"size_gib":10,"create_timeout_seconds":1.0,"late_success_delay_seconds":2.2}'

  # Full automated assertions (78 HTTP checks + 63 in-process event checks):
  python3 scripts/selftest.py --spawn
  PYTHONPATH=. python3 scripts/test_capacity_events.py
EOF
