#!/usr/bin/env bash
# Kubernetes failure, recovery, and scaling demo.
# Port-forwarding on :8080 is expected via kubectl -n emergency port-forward svc/request-service 8080:80.
set -euo pipefail
cd "$(dirname "$0")/.."; export BASE=${BASE:-http://localhost:8080}; K="kubectl -n emergency"
say(){ printf '\n\033[1;36m### %s\033[0m\n' "$*"; }
nodes(){ curl -s $BASE/admin/nodes | python3 -c "import sys,json;print(' '.join(f\"{n['node_id']}={n['state']}({n['role']})\" for n in json.load(sys.stdin)['nodes']))"; }

say "1a. STORAGE FAILURE: BEFORE"; python3 scripts/demo.py seed 30
say "    stop replica pod shard0-1 (scale StatefulSet 2 -> 1 so it stays down)"; $K scale sts/shard0 --replicas=1; sleep 6; nodes
say "    DURING: reads served from surviving replica, writes continue"
python3 scripts/demo.py check
for i in 1 2 3; do
  code=$(curl -s -o /dev/null -w "%{http_code}" -XPOST $BASE/resources -H 'content-type: application/json' -d '{"type":"food","location":"Mysuru"}')
  echo "POST /resources -> $code"; [ "$code" = "201" ]
done
say "    RESTART the pod: it comes back with an EMPTY emptyDir and is re-synced from shard0-0"
$K scale sts/shard0 --replicas=2; $K rollout status sts/shard0 --timeout=120s; sleep 6; nodes
python3 scripts/demo.py check

say "1b. FAST PRIMARY POD KILL: delete shard1-0 (restarts with empty disk, gated until re-synced from shard1-1)"
$K delete pod shard1-0 --wait=false
sleep 2; python3 scripts/demo.py check
$K rollout status sts/shard1 --timeout=120s; sleep 6; nodes
python3 scripts/demo.py check

say "2. APP POD RECOVERY: delete one request-service pod and one matching-service pod"
PF_POD=$(curl -s $BASE/health | python3 -c "import sys,json;print(json.load(sys.stdin).get('pod',''))" 2>/dev/null || true)
RS_POD=$($K get pods -l app=request-service -o json | python3 -c "import sys,json;p=[i['metadata']['name'] for i in json.load(sys.stdin)['items']];o=[x for x in p if x!='$PF_POD'];print((o or p)[0])")
MS_POD=$($K get pods -l app=matching-service -o jsonpath='{.items[0].metadata.name}')
$K delete pod "$RS_POD" "$MS_POD" --wait=false
for i in $(seq 1 6); do curl -s -m 3 $BASE/health || echo "(connection blip)"; echo; sleep 1; done
$K rollout status deploy/request-service deploy/matching-service --timeout=120s
$K get pods -l 'app in (request-service,matching-service)'

say "3. SCALING: request-service 2 -> 4, matching-service 2 -> 4"
$K scale deploy/request-service --replicas=4; $K scale deploy/matching-service --replicas=4
$K rollout status deploy/request-service deploy/matching-service --timeout=120s
for i in $(seq 1 8); do curl -s $BASE/health; echo; done | sort | uniq -c    # Several distinct pods are shown answering.
python3 scripts/demo.py burst 40                                              # Multiple matcher pods are listed under processed output.
