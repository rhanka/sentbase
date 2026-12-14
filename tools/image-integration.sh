#!/bin/bash
set -euo pipefail
image_id=$(cat tmp/ci/image-id)
test "$(docker image inspect "$image_id" --format '{{.Id}}')" = "$image_id"
toolchain=${TOOLCHAIN_IMAGE:?}
name="sentbase-image-gate-$$"
root=$PWD
# The disposable login of this gate: printable ASCII with boundary spaces and
# punctuation, held as the exact bytes the verifier document and the client
# carry between them.
OPENDB_PGWIRE_USER=opendb
OPENDB_PGWIRE_PASSWORD=' image gate:password! '
export OPENDB_PGWIRE_USER OPENDB_PGWIRE_PASSWORD
# The verifier document is staged in a disposable volume owned by the image
# user and mounted read-only, so the node reads a secret only it can open.
verifier_volume="$name-verifiers"
verifier_dir=/etc/opendb/pgwire
verifier_file=$verifier_dir/verifiers.json
scratch="$root/tmp/ci/$name"
rm -f tmp/ci/image-integration.json
cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then docker logs "$name" >&2 2>/dev/null || true; fi
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$name" "$verifier_volume" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$scratch"
}
trap cleanup EXIT
# The shared generator derives the document from the credential on private stdin.
mkdir -p "$scratch"
printf '[{"user":"%s","password_b64":"%s"}]' "$OPENDB_PGWIRE_USER" \
  "$(printf '%s' "$OPENDB_PGWIRE_PASSWORD" | base64 -w0)" |
  docker run --rm -i --user "$(id -u):$(id -g)" -v "$root:/workspace" -w /workspace -e HOME=/tmp \
    -e "VERIFIER_OUT=/workspace/tmp/ci/$name/verifiers.json" \
    "$toolchain" node --import tsx tools/pgwire-verifier-cli.ts
# Stage it as one owner-readable file in a volume the image user owns.
docker volume create "$verifier_volume" >/dev/null
docker run --rm --user 0 -v "$scratch:/source:ro" -v "$verifier_volume:/verifiers" --entrypoint sh \
  "$image_id" -ec 'cp /source/verifiers.json /verifiers/verifiers.json && \
    chown opendb:opendb /verifiers/verifiers.json && chmod 0600 /verifiers/verifiers.json && \
    test "$(stat -c %a:%u /verifiers/verifiers.json)" = "600:$(id -u opendb)"'
docker network create "$name" >/dev/null
# The libpq matrix takes the `database` alias for its one-at-a-time nodes, so
# it runs before the gate node below takes the same alias for the probes.
PGWIRE_LIBPQ_PREFIX="$name" IMAGE_ID="$image_id" NETWORK="$name" \
  VERIFIER_VOLUME="$verifier_volume" VERIFIER_DIR="$verifier_dir" ROOT="$root" \
  bash tools/image-pgwire-libpq.sh
docker volume create "$name" >/dev/null
docker run -d --name "$name" --network "$name" --network-alias database \
  -v "$name:/var/lib/opendb" -v "$verifier_volume:$verifier_dir:ro" \
  "$image_id" --node-id 1 --pgwire-verifier-file "$verifier_file" >/dev/null
test "$(docker inspect "$name" --format '{{.Config.User}}')" = opendb
wait_health() {
  for attempt in {1..30}; do
    if docker exec "$name" wget -q -O /dev/null http://127.0.0.1:8080/healthz; then return; fi
    sleep 1
  done
  echo 'Image health did not become ready' >&2
  return 1
}
probe() {
  docker run --rm -i --network "$name" -v "$root:/workspace:ro" -w /workspace \
    -e OPENDB_PGWIRE_USER -e OPENDB_PGWIRE_PASSWORD \
    "$toolchain" node --input-type=module - "$1" <<'JS'
import assert from 'node:assert/strict';
import pg from 'pg';
const client = new pg.Client({
  database: 'opendb',
  host: 'database',
  password: process.env.OPENDB_PGWIRE_PASSWORD,
  port: 5432,
  user: process.env.OPENDB_PGWIRE_USER
});
await client.connect();
try {
  if (process.argv[2] === 'write') {
    await client.query('CREATE TABLE image_gate (id INTEGER PRIMARY KEY, payload TEXT)');
    await client.query("INSERT INTO image_gate (id, payload) VALUES (1, 'persisted')");
  }
  const { rows } = await client.query('SELECT payload FROM image_gate WHERE id = 1');
  assert.deepEqual(rows, [{ payload: 'persisted' }]);
} finally { await client.end(); }
JS
}
wait_health
probe write
docker restart --time 5 "$name" >/dev/null
wait_health
probe recover
test "$(docker inspect "$name" --format '{{.Image}}')" = "$image_id"
docker run --rm -i --user "$(id -u):$(id -g)" -v "$root:/workspace" -w /workspace \
  -e IMAGE_ID="$image_id" -e SOURCE_SHA "${toolchain}" node --input-type=module - <<'JS'
import { readFileSync, writeFileSync } from 'node:fs';
const metadata = JSON.parse(readFileSync('tmp/ci/image-metadata.json', 'utf8'));
const imageDigest = metadata['containerimage.digest'];
if (!/^sha256:[a-f0-9]{64}$/.test(imageDigest)) throw Error('Invalid build digest');
writeFileSync('tmp/ci/image-integration.json', JSON.stringify({ result: 'success',
  sourceSha: process.env.SOURCE_SHA, imageDigest, imageId: process.env.IMAGE_ID,
  checks: ['sql-write-read', 'restart-recovery', 'pgwire-libpq-matrix'] }, null, 2) + '\n');
console.log(`image-integration: OK (sql-write-read, restart-recovery, pgwire-libpq-matrix); exercised ${imageDigest}; ${process.env.IMAGE_ID}`);
JS
