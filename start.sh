#!/usr/bin/env bash
# Startet den kompletten Stack und oeffnet die Dashboards.
# Beide Laeufe werden geladen: der verifizierte Demo-Lauf und der grosse Vergleichslauf.
set -euo pipefail
cd "$(dirname "$0")"

DEMO_RUN="demo-2026-12-03-soccer"
WIDE_RUN="wide-2026-12-04-soccer"
GRAFANA="http://localhost:3000"
CH_USER="${CH_USER:-oop}"
CH_PASSWORD="${CH_PASSWORD:-change_me}"

open_url() {
  if command -v open >/dev/null 2>&1; then open "$1"
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$1"
  else echo "    $1"
  fi
}

# Zaehlt die Ergebniszeilen eines Laufs in ClickHouse. 0 wenn noch nicht geladen.
loaded_rows() {
  docker compose exec -T clickhouse clickhouse-client \
    --user "$CH_USER" --password "$CH_PASSWORD" \
    -q "SELECT count() FROM oracle.crowd_summary FINAL WHERE run_id = '$1'" 2>/dev/null || echo 0
}

echo "==> Stack starten"
if ! docker compose up -d --build --wait; then
  echo "    Build fehlgeschlagen, versuche es offline mit den lokalen Images"
  docker compose up -d --no-build --pull never --wait
fi

echo
echo "==> Demo-Lauf pruefen"
docker compose logs --tail 4 demo-load

echo
echo "==> Grossen Vergleichslauf pruefen"
if [ "$(loaded_rows "$WIDE_RUN")" -gt 0 ]; then
  echo "    $WIDE_RUN liegt bereits in ClickHouse"
else
  echo "    $WIDE_RUN fehlt, wird geladen. Das dauert ein paar Minuten."
  docker compose run --rm --no-deps demo-load \
    python -m ingest.start_demo "datasets/demo/$WIDE_RUN"
fi

echo
echo "==> Stand"
docker compose exec -T clickhouse clickhouse-client --user "$CH_USER" --password "$CH_PASSWORD" -q "
SELECT c.run_id AS Lauf, c.observed_markets AS Maerkte,
       concat(toString(c.majority_correct_markets), '/', toString(c.majority_predictions)) AS Crowd,
       round(c.majority_accuracy * 100, 1) AS Prozent,
       w.wallets AS Wallets, w.mehrfach AS Mehrfach
FROM oracle.crowd_summary AS c FINAL
LEFT JOIN (SELECT run_id, count() AS wallets, countIf(is_repeated) AS mehrfach
           FROM oracle.wallet_ranking FINAL GROUP BY run_id) AS w USING (run_id)
ORDER BY Maerkte FORMAT PrettyCompact"

DEMO_URL="$GRAFANA/d/oracle-polygon/oracle-of-polygon?var-run_id=$DEMO_RUN&from=2026-11-21T15:00:00.000Z&to=2026-11-30T21:00:00.000Z"
WIDE_URL="$GRAFANA/d/oracle-polygon/oracle-of-polygon?var-run_id=$WIDE_RUN&from=2026-11-18T21:00:00.000Z&to=2026-12-02T05:00:00.000Z"
WALLET_URL="$GRAFANA/d/auffaellige-wallets/auffallige-wallets?var-run_id=$WIDE_RUN&var-min_trades=5&from=2026-11-18T21:00:00.000Z&to=2026-12-02T05:00:00.000Z"
KAFKA_URL="http://localhost:8080/ui/clusters/oop/all-topics/trades-$DEMO_RUN/messages"

echo
echo "==> Dashboards, Login admin / ${GF_PASSWORD:-change_me}"
echo
echo "  Demo-Lauf, 25 Spiele"
echo "  $DEMO_URL"
echo
echo "  Grosser Lauf, 331 Spiele"
echo "  $WIDE_URL"
echo
echo "  Auffaellige Wallets"
echo "  $WALLET_URL"
echo
echo "  Kafka UI"
echo "  $KAFKA_URL"
echo

if [ "${1:-}" != "--no-open" ]; then
  for url in "$DEMO_URL" "$WIDE_URL" "$WALLET_URL" "$KAFKA_URL"; do
    open_url "$url"
  done
fi
