#!/usr/bin/env bash
# Storage failure and recovery demo on Docker Compose; stack must be started with docker compose up -d --build.
set -euo pipefail
cd "$(dirname "$0")/.."; export BASE=${BASE:-http://localhost:8080}
say(){ printf '\n\033[1;36m### %s\033[0m\n' "$*"; }
say "BEFORE: seed data and show distribution"; python3 scripts/demo.py seed 30
say "FAILURE: stop shard0-a"; docker compose stop shard0-a; sleep 6
curl -s $BASE/admin/nodes | python3 -c "import sys,json;[print(' ',n['node_id'],n['state'],n['role']) for n in json.load(sys.stdin)['nodes']]"
say "DURING: all data still readable from surviving replica; new writes still succeed"
python3 scripts/demo.py check
for i in 1 2 3 4 5; do
  code=$(curl -s -o /dev/null -w "%{http_code}" -XPOST $BASE/resources -H 'content-type: application/json' -d '{"type":"water","location":"Mysuru"}')
  echo "POST /resources -> $code"
  [ "$code" = "201" ]
done
say "RECOVERY: wipe the node's container (empty disk) and start it again"
docker compose rm -f shard0-a >/dev/null; docker compose up -d shard0-a; sleep 8
say "AFTER: shard0-a and shard0-b must hold identical counts"
python3 scripts/demo.py check
curl -s $BASE/admin/shards | python3 -c "import sys,json;s=json.load(sys.stdin)['shards'][0]['nodes'];assert s[0]['stats']['total']==s[1]['stats']['total'] and s[0]['state']==s[1]['state']=='alive',s;print('VERIFIED: shard 0 replicas converged:',s[0]['stats']['total'],'keys each')"
