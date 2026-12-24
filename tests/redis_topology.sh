#!/usr/bin/env bash
set -euo pipefail

export REDIS_TOPOLOGY=${1:?expected cluster or sentinel}
node=$(docker run -d --rm redis:7-alpine redis-server --protected-mode no)
trap 'docker rm -f "$node" >/dev/null' EXIT
export REDIS_TEST_HOST
REDIS_TEST_HOST=$(docker inspect -f '{{.NetworkSettings.Networks.bridge.IPAddress}}' "$node")
export REDIS_URL="redis://$REDIS_TEST_HOST:6379"
export METRICS_TEST_PREFIX="metrics_${node:0:12}"

run() { docker exec "$node" "$@"; }
case "$REDIS_TOPOLOGY" in
    cluster)
        for port in {7000..7005}; do
            run mkdir "/tmp/$port"
            run redis-server --port "$port" --dir "/tmp/$port" --daemonize yes \
                --protected-mode no --cluster-enabled yes --cluster-node-timeout 2000 \
                --enable-debug-command yes --cluster-announce-ip "$REDIS_TEST_HOST"
        done
        run redis-cli --cluster create "$REDIS_TEST_HOST":{7000,7001,7002,7003,7004,7005} \
            --cluster-replicas 1 --cluster-yes
        for _ in {1..100}; do
            if run redis-cli -p 7000 cluster info | grep -q 'cluster_state:ok'; then break; fi
            sleep 0.1
        done
        ;;
    sentinel)
        run mkdir /tmp/primary /tmp/replica
        run redis-server --port 6381 --daemonize yes --protected-mode no --dir /tmp/primary --repl-diskless-sync-delay 0
        run redis-server --port 6380 --daemonize yes --protected-mode no --dir /tmp/replica \
            --replicaof "$REDIS_TEST_HOST" 6381
        run sh -c 'printf "%s\n" "port 26379" "protected-mode no" "sentinel monitor mymaster $1 6381 1" > /tmp/sentinel.conf
            redis-server /tmp/sentinel.conf --sentinel --daemonize yes' sh "$REDIS_TEST_HOST"
        ;;
    *) exit 2 ;;
esac

run redis-server --version
uv run python -c 'import redis; print("redis-py", redis.__version__)'
uv run pytest tests/test_{recording,background,info,render,maintenance,redis,exemplars,contract}.py
