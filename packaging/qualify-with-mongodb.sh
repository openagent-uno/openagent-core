#!/usr/bin/env bash
# Run installed-wheel acceptance against a disposable, single-node replica set.
set -euo pipefail

if [[ -n "${OPENAGENT_TEST_MONGODB_URI:-}" ]]; then
    exec "$@"
fi

# MongoDB 8.0.17 from Docker Official Images on Amazon ECR Public.
mongo_image='public.ecr.aws/docker/library/mongo@sha256:9814652e33f0cf8b9fddea8b46dfc9d8e19b130dcfdd7b510ca58bb0d40c8b71'
mongo_container=$(docker run --detach --rm --publish 127.0.0.1:27017:27017 "$mongo_image" \
    mongod --replSet oa_qualification --bind_ip_all --wiredTigerCacheSizeGB 0.25)
trap 'docker stop "$mongo_container" >/dev/null 2>&1 || true' EXIT

mongo() {
    docker exec "$mongo_container" mongosh --quiet --norc --host localhost --port 27017 --eval "$1"
}

for attempt in {1..30}; do
    if mongo 'db.adminCommand({ping: 1}).ok' >/dev/null 2>&1; then
        mongo 'rs.initiate({_id:"oa_qualification",members:[{_id:0,host:"localhost:27017"}]})' >/dev/null
        break
    fi
    sleep 1
done

for attempt in {1..30}; do
    if [[ "$(mongo 'db.hello().isWritablePrimary' 2>/dev/null || true)" == true ]]; then
        OPENAGENT_TEST_MONGODB_URI='mongodb://localhost:27017/?replicaSet=oa_qualification' "$@"
        exit
    fi
    sleep 1
done

echo "MongoDB qualification replica set failed to elect its primary" >&2
exit 1
