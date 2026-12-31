#!/usr/bin/env bash
# Orders API under load, one rate after another: ./samples/load/run.sh 100 300 600
# Relay settings go through the environment, such as Outbox__MarkBatchSize=10
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1 # keeps Git Bash from rewriting container paths

duration=${DURATION:-30s}
api=samples/OutboxKit.Sample.OrdersApi

cleanup() {
  [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  docker rm -f outbox-load-db outbox-load-mq >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run -d --name outbox-load-db -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=orders -p 15439:5432 postgres:18-alpine >/dev/null
docker run -d --name outbox-load-mq -p 15679:5672 -p 15689:15672 rabbitmq:4-management-alpine >/dev/null
until docker exec outbox-load-db pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep 1; done
until docker exec outbox-load-mq rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1; do sleep 1; done

dotnet build "$api" -c Release -v q --nologo
export ConnectionStrings__orders="Host=127.0.0.1;Port=15439;Database=orders;Username=postgres"
export ConnectionStrings__rabbitmq="amqp://127.0.0.1:15679"
export ASPNETCORE_URLS=http://0.0.0.0:5190 Logging__LogLevel__Default=Warning
dotnet "$api/bin/Release/net10.0/OutboxKit.Sample.OrdersApi.dll" &
pid=$!
until curl -sf http://127.0.0.1:15689 >/dev/null; do sleep 1; done
until curl -sf http://127.0.0.1:5190/health >/dev/null; do sleep 1; done

# a queue nobody reads, so the broker has somewhere to put the messages
docker exec outbox-load-mq rabbitmqadmin declare queue --name load --type classic --durable true >/dev/null
docker exec outbox-load-mq rabbitmqadmin declare binding --source orders --destination load --destination-type queue --routing-key '#' >/dev/null

load() {
  docker run --rm -i --add-host host.docker.internal:host-gateway \
    -e RATE="$1" -e DURATION="$2" -e BASE_URL=http://host.docker.internal:5190 \
    grafana/k6:latest run --quiet - < samples/load/orders.js 2>/dev/null
}

# the first seconds are JIT and cold connections, so they don't count
load 200 10s >/dev/null || true

for rate in "$@"; do
  docker exec outbox-load-db psql -q -U postgres orders -c 'TRUNCATE outbox_messages, orders'
  echo "== $rate orders a second for $duration"
  # k6 exits with an error when a threshold fails, and the numbers are still worth printing
  { load "$rate" "$duration" || true; } | grep -E 'http_req_duration|(dropped_iterations|checks_failed)\.'
  docker exec -i outbox-load-db psql -U postgres orders < samples/load/lag.sql
done
