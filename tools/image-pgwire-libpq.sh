#!/bin/bash
# Nine-cell libpq sslmode matrix against the exact node image (BR01-EX2).
# Three server configurations (TLS allow, TLS absent, TLS require) meet the
# three client sslmodes (require, prefer, disable). The caller owns the
# isolated network, the staged verifier volume and the fixture credentials;
# this script owns one disposable node container and data volume per
# configuration, run one at a time under the network alias `database`, which
# the committed server certificate carries as a DNS name. Success runs
# SELECT 1 and checks \conninfo for the expected TLS status; the two refused
# cells assert the TLS-unavailable and plaintext-refusal diagnostics.
set -euo pipefail
image_id=${IMAGE_ID:?IMAGE_ID is required}
pg_image=${L03_PG_IMAGE:?L03_PG_IMAGE is required}
network=${NETWORK:?NETWORK is required}
verifier_volume=${VERIFIER_VOLUME:?VERIFIER_VOLUME is required}
verifier_dir=${VERIFIER_DIR:?VERIFIER_DIR is required}
root=${ROOT:?ROOT is required}
prefix=${PGWIRE_LIBPQ_PREFIX:?PGWIRE_LIBPQ_PREFIX is required}
user=${OPENDB_PGWIRE_USER:?OPENDB_PGWIRE_USER is required}
password=${OPENDB_PGWIRE_PASSWORD:?OPENDB_PGWIRE_PASSWORD is required}
verifier_file=$verifier_dir/verifiers.json
fixtures=$root/tests/parity/fixtures/pgwire
tls_volume=$prefix-libpq-tls
tls_dir=/etc/opendb/pgwire-tls
client_ca=/fixtures/ca.pem

cleanup() {
  for cfg in allow plain require; do
    docker rm -f "$prefix-libpq-$cfg" >/dev/null 2>&1 || true
    docker volume rm "$prefix-libpq-$cfg-data" >/dev/null 2>&1 || true
  done
  docker volume rm "$tls_volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Stage the disposable certificate pair in a volume the image user owns: the
# key is owner-only, like the verifier the node loads beside it.
docker volume create "$tls_volume" >/dev/null
docker run --rm --user 0 -v "$fixtures:/fixtures:ro" -v "$tls_volume:/tls" --entrypoint sh \
  "$image_id" -ec 'cp /fixtures/server-cert.pem /fixtures/ca.pem /tls/ && \
    cp /fixtures/server-key.pem /tls/server-key.pem && \
    chown -R opendb:opendb /tls && \
    chmod 0644 /tls/server-cert.pem /tls/ca.pem && chmod 0600 /tls/server-key.pem && \
    test "$(stat -c %a:%u /tls/server-key.pem)" = "600:$(id -u opendb)"'

wait_health() {
  for attempt in {1..30}; do
    if docker exec "$prefix-libpq-$1" wget -q -O /dev/null http://127.0.0.1:8080/healthz; then return; fi
    sleep 1
  done
  echo "libpq node $1 did not become ready" >&2
  docker logs "$prefix-libpq-$1" >&2 || true
  return 1
}

start() {
  cfg=$1
  tls_mount=()
  tls_args=()
  if [ "$cfg" != plain ]; then
    tls_mount=(-v "$tls_volume:$tls_dir:ro")
    tls_args=(--pgwire-tls-cert "$tls_dir/server-cert.pem" \
      --pgwire-tls-key "$tls_dir/server-key.pem" --pgwire-tls-mode "$cfg")
  fi
  docker volume create "$prefix-libpq-$cfg-data" >/dev/null
  docker run -d --name "$prefix-libpq-$cfg" --network "$network" --network-alias database \
    -v "$prefix-libpq-$cfg-data:/var/lib/opendb" -v "$verifier_volume:$verifier_dir:ro" \
    "${tls_mount[@]}" "$image_id" --node-id 1 --pgwire-verifier-file "$verifier_file" \
    "${tls_args[@]}" >/dev/null
  test "$(docker inspect "$prefix-libpq-$cfg" --format '{{.Config.User}}')" = opendb
  wait_health "$cfg"
}

stop() {
  docker rm -f "$prefix-libpq-$1" >/dev/null 2>&1 || true
  docker volume rm "$prefix-libpq-$1-data" >/dev/null 2>&1 || true
}

expected() {
  case "$1/$2" in
    allow/require|allow/prefer|require/require|require/prefer) echo tls ;;
    allow/disable|plain/prefer|plain/disable) echo plain ;;
    plain/require) echo fail-tls ;;
    require/disable) echo fail-plain ;;
  esac
}

fail_cell() {
  echo "libpq cell $cfg/$mode ($want) failed, psql exit $status:" >&2
  printf '%s\n' "$out" >&2
  exit 1
}

cell() {
  cfg=$1
  mode=$2
  want=$3
  conn="host=database port=5432 dbname=opendb user=$user sslmode=$mode \
sslrootcert=$client_ca gssencmode=disable channel_binding=prefer connect_timeout=5"
  # The password reaches docker only through this child's environment, which
  # docker forwards by the pass-through `-e PGPASSWORD`: argv carries the
  # variable name, never `-e PGPASSWORD=value`.
  if out=$(PGPASSWORD="$password" docker run --rm --network "$network" --entrypoint psql \
      -e HOME=/tmp -e PGPASSWORD -v "$fixtures:/fixtures:ro" \
      "$pg_image" "$conn" -v ON_ERROR_STOP=1 -Atqc '\conninfo' -qc 'SELECT 1' 2>&1); then
    status=0
  else
    status=$?
  fi
  # \conninfo prints an `SSL connection (protocol: ...)` line only on an
  # encrypted connection, so its absence is the plaintext discriminator.
  case "$want" in
    tls) test "$status" -eq 0 && grep -q '^SSL connection (protocol: TLS' <<<"$out" \
        && grep -qx '1' <<<"$out" || fail_cell ;;
    plain) test "$status" -eq 0 && ! grep -q '^SSL connection' <<<"$out" \
        && grep -qx '1' <<<"$out" || fail_cell ;;
    fail-tls) test "$status" -ne 0 \
        && grep -q 'server does not support SSL, but SSL was required' <<<"$out" || fail_cell ;;
    fail-plain) test "$status" -ne 0 && grep -q 'pgwire access rejected' <<<"$out" \
        && grep -q 'no encryption' <<<"$out" || fail_cell ;;
  esac
  echo "pgwire-libpq: $cfg sslmode=$mode -> $want OK"
}

for cfg in allow plain require; do
  start "$cfg"
  for mode in require prefer disable; do
    cell "$cfg" "$mode" "$(expected "$cfg" "$mode")"
  done
  stop "$cfg"
done
echo 'pgwire-libpq: all nine sslmode cells passed'
