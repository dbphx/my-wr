#!/bin/bash
# Three sales open together: without shared limits, with them, and with few
# places while the leading controller is killed. About three minutes. Needs `make up`.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose "$@" 2>/dev/null; }
restore() { dc start controller-1 controller-2 >/dev/null || true; }
trap restore EXIT
go build -o bin/wrsales ./cmd/wrsales
echo "== without shared limits"; ./bin/wrsales -places 60 -no-limits
echo "== with shared limits"; ./bin/wrsales -places 60
echo "== with shared limits and few places, leading controller killed after 15 s"
./bin/wrsales -places 12 & run=$!
sleep 15
for c in controller-1 controller-2; do
  if dc exec -T $c wget -qO- http://127.0.0.1:8080/metrics | grep -q '^wr_controller_leader 1'; then
    echo "kill $c"; dc kill $c >/dev/null; break
  fi
done
wait $run

echo "== most numbers called within any second, per run (from Postgres)"
dc exec -T postgres psql -U wr -At -F ' ' -c "WITH c AS (
    SELECT split_part(event_id, '-', 2) AS run, at,
      to_no - COALESCE(lag(to_no) OVER (PARTITION BY event_id ORDER BY to_no), 0) AS n
    FROM calls WHERE event_id LIKE 'sale-%' AND at > now() - interval '$((SECONDS + 1)) seconds'),
  w AS (SELECT run, sum(n) OVER (PARTITION BY run ORDER BY at RANGE BETWEEN CURRENT ROW AND '999 ms' FOLLOWING) AS n FROM c)
  SELECT max(n) FROM w GROUP BY run ORDER BY run"
