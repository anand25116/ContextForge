#!/usr/bin/env bash
# CI check, run after `register-cdc` and a fast replay: every change to the shop schema must
# have reached Kafka. Reference tables (seeded before CDC started) arrive through the initial
# snapshot, one message per row. Tables the simulator writes need at least one message per
# row, and orders must show updates, not just final states.
set -euo pipefail

TABLES="product_categories sellers products customers orders order_items order_payments order_reviews"
SNAPSHOT_ONLY=" product_categories sellers products "
PGUSER="${POSTGRES_USER:-contextforge}"
PGDB="${POSTGRES_DB:-contextforge}"

dc() { docker compose --profile lake "$@"; }

rows() {
  dc exec -T postgres psql -U "$PGUSER" -d "$PGDB" -tAc "SELECT count(*) FROM shop.$1"
}

# Sum of end offsets over the topic's partitions = messages written (no compaction).
messages() {
  dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "contextforge.shop.$1" 2>/dev/null \
    | awk -F: '{ total += $3 } END { print total + 0 }'
}

deadline=$((SECONDS + 240))
previous=""
while :; do
  ok=1
  current=""
  for t in $TABLES; do
    r=$(rows "$t")
    m=$(messages "$t")
    current+="$t=$m/$r "
    if [[ "$SNAPSHOT_ONLY" == *" $t "* ]]; then
      [[ "$m" -eq "$r" ]] || ok=0
    else
      [[ "$m" -ge "$r" ]] || ok=0
    fi
  done
  echo "messages/rows: $current"
  # Done once every table is covered and nothing moved since the last poll.
  if [[ $ok -eq 1 && "$current" == "$previous" ]]; then
    break
  fi
  if (( SECONDS > deadline )); then
    echo "CDC did not catch up within 240s" >&2
    exit 1
  fi
  previous="$current"
  sleep 5
done

orders_rows=$(rows orders)
orders_msgs=$(messages orders)
if (( orders_msgs <= orders_rows )); then
  echo "expected order status updates in the stream ($orders_msgs messages, $orders_rows rows)" >&2
  exit 1
fi
echo "CDC OK"
