#!/usr/bin/env bash
# End-to-end checks of the built image against real MongoDB replica sets and a
# stub API Gateway management endpoint. Needs only docker.
#
#   test/docker/scenarios.sh                    builds the image from this tree
#   IMAGE=<ref> test/docker/scenarios.sh        tests an existing image instead
#   MONGO_VERSIONS="8.0" test/docker/scenarios.sh
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
MONGO_VERSIONS="${MONGO_VERSIONS:-7.0 8.0}"
P=sf-scenarios
NET=$P-net GW=$P-gw DB=$P-mongo DONOR=$P-donor APP=$P-app
ENDPOINT=http://$GW:8080
failures=0

cleanup() {
  docker rm -f $APP $DB $DONOR $GW >/dev/null 2>&1
  docker network rm $NET >/dev/null 2>&1
}
trap cleanup EXIT

check() { # name, condition result (0 = pass), detail
  if [ "$2" -eq 0 ]; then echo "  PASS $1"; else echo "  FAIL $1 ($3)"; failures=$((failures + 1)); fi
}

if [ -z "${IMAGE:-}" ]; then
  IMAGE=subscriber-fanout:scenarios
  docker build -q -t $IMAGE "$ROOT" >/dev/null || { echo "image build failed"; exit 1; }
fi
echo "image: $IMAGE"

replset() { # container, mongo version
  docker run -d --rm --name "$1" --network $NET "mongo:$2" --replSet rs0 --bind_ip_all >/dev/null
  for _ in $(seq 1 60); do docker exec "$1" mongosh --quiet --eval 'db.runCommand({ping: 1}).ok' >/dev/null 2>&1 && break; sleep 1; done
  docker exec "$1" mongosh --quiet --eval "rs.initiate({_id: 'rs0', members: [{_id: 0, host: '$1:27017'}]}).ok" >/dev/null
  for _ in $(seq 1 60); do [ "$(docker exec "$1" mongosh --quiet --eval 'db.hello().isWritablePrimary')" = true ] && break; sleep 1; done
}
mongo() { docker exec -e STALE="${STALE:-}" $DB mongosh --quiet bike4mind --eval "$1"; }
start_app() {
  docker run -d --name $APP --network $NET -e MONGODB_URI="mongodb://$DB:27017/bike4mind?replicaSet=rs0" -e STAGE=scenarios \
    -e WEBSOCKET_MANAGEMENT_ENDPOINT=$ENDPOINT -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID=x -e AWS_SECRET_ACCESS_KEY=x \
    "$IMAGE" >/dev/null
  for _ in $(seq 1 30); do docker logs $APP 2>&1 | grep -q 'delivery budget' && break; sleep 1; done
  sleep 2
}
# requests the stub saw: method, connection id, text the body must contain
requests() { docker logs $GW 2>&1 | grep -F "\"method\":\"$1\",\"path\":\"/@connections/$2\"" | grep -c -F -- "${3:-}"; }

for version in $MONGO_VERSIONS; do
  echo "MongoDB $version"
  docker network create $NET >/dev/null
  docker run -d --rm --name $GW --network $NET node:24-trixie-slim node -e '
    require("http").createServer((req, res) => {
      let body = "";
      req.on("data", c => (body += c));
      req.on("end", () => {
        console.log(JSON.stringify({ method: req.method, path: req.url, body }));
        res.statusCode = req.method === "DELETE" ? 204 : 200;
        res.end();
      });
    }).listen(8080);' >/dev/null

  # A resume token from a set that is gone before this one starts, so its position is
  # older than anything in this set's oplog.
  replset $DONOR "$version"
  STALE="$(docker exec $DONOR mongosh --quiet --eval '
    const c = db.getSiblingDB("donor").t, cs = c.watch();
    c.insertOne({});
    let e;
    while (!(e = cs.tryNext()));
    print(JSON.stringify(e._id));')"
  docker rm -f $DONOR >/dev/null
  replset $DB "$version"

  mongo '
    const sub = id => [{ endpoint: "'$ENDPOINT'", connectionId: id, clientId: id }];
    const q = (collectionName, query, fields, id, extra = {}) =>
      ({ collectionName, queryId: id, query, fields, subscribers: sub(id), createdAt: new Date(), updatedAt: new Date(), ...extra });
    db.querySubscriptions.insertMany([
      q("sessions", { name: "x" }, {}, "c-shared"),
      q("notes", { title: { $regex: "^x" } }, {}, "c-dedicated"),
      q("tasks", { k: 1 }, { k: 1, mark: 1 }, "c-projected"),
      q("stale", {}, {}, "c-stale-shared"),
      q("staleNotes", { title: { $regex: "^x" } }, {}, "c-stale-dedicated", { lastChange: process.env.STALE }),
    ]);
    db.subscriberFanoutCursors.insertOne({ collectionName: "stale", resumeToken: process.env.STALE, updatedAt: new Date() });' >/dev/null

  start_app
  mongo '
    db.sessions.insertMany([{ name: "x", mark: "m-1" }, { name: "y", mark: "m-2" }]);
    db.notes.insertMany([{ title: "xyz", mark: "m-3" }, { title: "abc", mark: "m-4" }]);
    db.tasks.insertOne({ k: 1, mark: "m-5", secret: "s-5" });
    db.stale.insertOne({ mark: "m-6" });
    db.staleNotes.insertOne({ title: "xa", mark: "m-7" });' >/dev/null
  sleep 8

  check "shared stream delivers the matching change only" $([ "$(requests POST c-shared m-1)" = 1 ] && [ "$(requests POST c-shared m-2)" = 0 ]; echo $?) \
    "m-1: $(requests POST c-shared m-1), m-2: $(requests POST c-shared m-2)"
  check "dedicated stream (\$regex) delivers the matching change only" $([ "$(requests POST c-dedicated m-3)" = 1 ] && [ "$(requests POST c-dedicated m-4)" = 0 ]; echo $?) \
    "m-3: $(requests POST c-dedicated m-3), m-4: $(requests POST c-dedicated m-4)"
  check "projection keeps named fields and drops the rest" $([ "$(requests POST c-projected m-5)" = 1 ] && [ "$(requests POST c-projected s-5)" = 0 ]; echo $?) \
    "with mark: $(requests POST c-projected m-5), with secret: $(requests POST c-projected s-5)"
  expired=$(docker logs $APP 2>&1 | grep -c 'Resume token expired for')
  check "both streams with a stale resume token reopen live" $([ "$expired" -ge 2 ]; echo $?) "$expired expired lines"
  check "their subscribers are disconnected to refetch" \
    $([ "$(requests DELETE c-stale-shared)" -ge 1 ] && [ "$(requests DELETE c-stale-dedicated)" -ge 1 ]; echo $?) \
    "DELETE shared: $(requests DELETE c-stale-shared), dedicated: $(requests DELETE c-stale-dedicated)"
  stored=$(mongo 'const c = db.subscriberFanoutCursors.findOne({ collectionName: "stale" }); const s = db.querySubscriptions.findOne({ queryId: "c-stale-dedicated" });
    print([c?.resumeToken, s?.lastChange].filter(t => t === process.env.STALE).length)')
  check "the stale tokens are no longer stored" $([ "$stored" = 0 ]; echo $?) "$stored still stored"

  t0=$(date +%s%N)
  docker stop -t 10 $APP >/dev/null
  elapsed_ms=$(( ($(date +%s%N) - t0) / 1000000 ))
  code=$(docker inspect -f '{{.State.ExitCode}}' $APP)
  check "SIGTERM exits 0 within 8s" $([ "$code" = 0 ] && [ $elapsed_ms -lt 8500 ]; echo $?) "exit $code after ${elapsed_ms}ms"
  docker rm $APP >/dev/null

  mongo 'db.sessions.insertOne({ name: "x", mark: "m-8" })' >/dev/null
  start_app
  sleep 4
  check "a restart resumes from the saved position" $([ "$(requests POST c-shared m-8)" = 1 ] && [ "$(requests POST c-shared m-1)" = 1 ]; echo $?) \
    "m-8: $(requests POST c-shared m-8), m-1: $(requests POST c-shared m-1)"

  cleanup
done

echo "$failures failed"
[ $failures -eq 0 ]
