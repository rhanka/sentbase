#!/bin/bash
# The offline test of the recovery runner image (BR19-EX1/EX2; BRANCH.md Lot 12).
#
# It runs the exact image `make runner-image` built — by its ID, never a tag someone could move — and proves
# what the owner decision asks of it (cross review round 1, finding group F):
#
#   1. Every container runs the image by its **ID**, and the step checks that its `docker image inspect` of that
#      ID returns the same ID. Those containers carry no `config.json`, so no step can put a `binaries` block in
#      front of the runner: the configuration is the image's own default.
#   2. The binaries tested are the installed ones, `/usr/local/bin/s5cmd` and `/usr/local/bin/kubectl`. A
#      container created from the exact inspected ID has each installed binary replaced by a tampered
#      executable and is committed as a derived image: the image's root filesystem mounts read-only at run
#      time in the steps below, so no running step can overwrite them in place, and the committed image is
#      the one place the installed path can change. The baked manifest is left untouched, so
#      it still pins the digests the register carries. The pin, the digest the tampered file actually has (read on
#      the host and inside the derived container) and the refusal are written as separate values: a comparison of
#      a number with itself cannot pass.
#   3. The refusal is observed rather than assumed: production `doctor` under the default configuration must
#      refuse each tampered file with a digest mismatch naming the binary, its installed path and both digests,
#      expected pin and actual. The tampered files are executable scripts that would write a marker in `/tmp`;
#      the marker is checked in the same container that ran `doctor`, so a refused binary that ran fails here
#      rather than being assumed not to.
#   4. The exit status is the CLI's own, with no `|| true`: an invocation that binds, reports or refuses reports a
#      status the step reads, and `doctor` must report both bindings at their installed paths with the pins the
#      register carries.
#   5. The image reaches an HTTPS host with the CA bundle it bakes. This host resolves no network from inside a
#      container, so `make runner-image-test` passes the network mode it can give; an offline run proves instead
#      that the CA bundle is there, and the report says which of the two it proved.
#
# The derived image is also what makes the tamper case reach the digest check. Image mode refuses, before it
# hashes, a file that is not executable, not root-owned, writable by anyone, or on a writable mount; a tampered
# copy on a scratch mount fails those preconditions first and proves nothing about the pin. Replacing the
# installed binary in a derived image keeps every precondition — root-owned mode 0555 at the canonical path,
# root-owned unwritable parents, a read-only mount under `--read-only` — so the refusal observed is the digest
# mismatch itself, from the image's own probe, with no injected stand-in.
#
# Nothing is bind-mounted over a path the image owns: the config a step reads lives under /script, and the
# directory a step writes is the empty `tmpfs` the container itself owns.
set -euo pipefail

image=${1:?usage: recovery-image-test.sh <image-id> <digests.json> [network]}
digests=${2:?the digest list that must equal the one baked into the image}
network=${3:-none}

test "$(docker image inspect "$image" --format '{{.Id}}')" = "$image" || {
  printf 'runner-image-test: %s is not the ID of a local image\n' "$image" >&2
  exit 1
}
work=$(pwd)/tmp/ci/image-test
rm -rf "$work"
mkdir -p "$work/script"
report=$(pwd)/tmp/ci/runner-image-test.json

# The digests the register pins, as `make runner-image` passed them to the build.
digest_of() { node -e 'process.stdout.write(require(process.argv[1]).binaries[process.argv[2]].sha256)' "$digests" "$1"; }
s5cmd_digest=$(digest_of s5cmd)
kubectl_digest=$(digest_of kubectl)

fail() {
  printf 'runner-image-test: %s\n' "$1" >&2
  exit 1
}

# Every container starts from the ID this script inspected, never from a tag: a tag can move, an ID cannot, and
# the probe below re-reads the ID of the reference it was given so a moved tag fails the step instead of testing
# something else. The root filesystem is read-only and `/tmp` is its only writable path; the options come before
# the image name, which is what `docker run` reads them from.
image_run() { docker run --rm --read-only --tmpfs /tmp --network "$network" "$@"; }
# A shell step: the image's entrypoint is the CLI, so `/bin/sh -c` is named explicitly.
shell() { image_run --entrypoint /bin/sh "$image" -c "$1"; }
# The `node` the image ships, for the steps that need to read a document rather than a file.
node_run() { image_run --entrypoint /usr/local/bin/node "$image" "$@"; }

# 1. Identity: the image runs as its own non-root user, carries no container client it would spawn unbound, and
#    hands every step the home the recovery CLI writes under.
test "$(docker image inspect "$image" --format '{{.Config.User}}')" = "1000:1000" || fail 'the image does not run as 1000:1000'
test "$(shell 'id -u')" = 1000 || fail 'the image does not run as uid 1000'
test -z "$(shell 'command -v docker')" || fail 'the image carries a docker executable'
test "$(shell 'printf %s "$HOME"')" = /home/sentbase || fail 'HOME is not the runner user home'

# 2. The installed binaries hash to the register's executable digests, and the manifest the image baked is the
#    register's manifest.
for name in s5cmd kubectl; do
  pin=$(eval "printf %s \"\${${name}_digest}\"")
  actual=$(shell "sha256sum /usr/local/bin/$name | cut -d' ' -f1")
  test "$actual" = "$pin" || fail "/usr/local/bin/$name hashes to $actual, the register pins $pin"
done
baked=$(node_run -e 'process.stdout.write(require("node:fs").readFileSync("/usr/local/lib/sentbase-recovery/baked-digests.json", "utf8"))')
node - "$baked" "$digests" <<'JS' || fail 'the baked manifest is not the register manifest'
const [baked, expected] = process.argv.slice(2);
const actual = JSON.parse(baked);
const want = JSON.parse(require("node:fs").readFileSync(expected, "utf8"));
if (actual.platform !== want.platform) { console.error(`baked platform ${actual.platform}, register ${want.platform}`); process.exit(1); }
for (const name of Object.keys(want.binaries)) {
  if (actual.binaries?.[name]?.sha256 !== want.binaries[name].sha256) { console.error(`${name}: ${actual.binaries?.[name]?.sha256}`); process.exit(1); }
  if (actual.binaries?.[name]?.path !== want.binaries[name].path) { console.error(`${name}: ${actual.binaries?.[name]?.path}`); process.exit(1); }
}
JS

# 3. `doctor` binds both installed binaries in image mode under the default configuration: the config names a
#    cluster and a bucket and **no binary**, so the only pins in play are the ones the image baked, and the
#    findings carry the installed path, the pin and the digest of each file. The live side is unreachable
#    offline, which `doctor` reports; this step reads the bindings, not the cluster.
cat > "$work/config.json" <<'JSON'
{
  "tenant": "t",
  "cluster": "c",
  "profile": "standard",
  "source": {
    "transport": "kubectl",
    "namespace": "pg",
    "pod": "db-1",
    "container": "postgres",
    "pgdata": "/var/lib/postgresql/data",
    "spool": "/var/lib/postgresql/spool",
    "role": "postgres",
    "replicationRole": "replicator",
    "failureDomain": "eu-west-1a"
  },
  "targets": [
    {
      "name": "primary",
      "bucket": "sentbase-archive",
      "endpoint": "http://127.0.0.1:9000",
      "region": "eu-west-1",
      "failureDomain": "eu-west-1b",
      "required": true,
      "credentialsEnv": {
        "writer": { "accessKey": "WRITER_KEY", "secretKey": "WRITER_SECRET" },
        "reader": { "accessKey": "READER_KEY", "secretKey": "READER_SECRET" },
        "pruner": { "accessKey": "PRUNER_KEY", "secretKey": "PRUNER_SECRET" }
      }
    }
  ],
  "encryption": { "mode": "none" },
  "schedule": { "pollSeconds": 30, "heartbeatSeconds": 60, "baseBackup": "daily" },
  "retention": { "baseBackups": 7 }
}
JSON
creds=(-e WRITER_KEY=a -e WRITER_SECRET=b -e READER_KEY=c -e READER_SECRET=d -e PRUNER_KEY=e -e PRUNER_SECRET=f)
# `doctor` writes its report **on stdout** and exits non-zero, by contract, when a finding is level 3 — offline
# it reports an unreachable cluster. The status is therefore read, not discarded, and the report is what this
# step checks: a step that could not write a report fails here rather than passing the binding check below.
status=0
image_run "${creds[@]}" -v "$work/config.json:/cfg/config.json:ro" "$image" doctor --config /cfg/config.json \
  > "$work/doctor.json" || status=$?
test "$status" = 3 || fail "doctor exited $status, and its contract is 3 when it reports a level-3 finding"
node - "$work/doctor.json" "$s5cmd_digest" "$kubectl_digest" <<'JS' || fail 'doctor did not report both bindings'
const [path, s5cmd, kubectl] = process.argv.slice(2);
const report = JSON.parse(require("node:fs").readFileSync(path, "utf8"));
const findings = report.findings ?? [];
const mode = findings.filter((finding) => finding.check === "binary-mode");
if (mode.length !== 1 || !mode[0].detail.includes("image")) {
  console.error(`binary-mode: ${JSON.stringify(mode)}`);
  process.exit(1);
}
const bound = (name, digest) => findings.some((finding) =>
  finding.check === "binary-binding" && finding.level === 0 &&
  finding.detail.startsWith(`${name} /usr/local/bin/${name} `) && finding.detail.includes(`sha256:${digest}`));
if (!bound("s5cmd", s5cmd)) { console.error(`s5cmd is not bound at its installed path: ${JSON.stringify(findings)}`); process.exit(1); }
if (!bound("kubectl", kubectl)) { console.error("kubectl is not bound at its installed path"); process.exit(1); }
if (findings.some((finding) => finding.check === "binary-binding" && finding.level !== 0)) {
  console.error("a binding of an untampered binary was refused");
  process.exit(1);
}
JS

# 4. A derived image committed from a container created from the exact inspected ID, with each installed
#    binary replaced by a tampered executable. A bare image ID in a Dockerfile `FROM` is resolved by the
#    builder as a registry name and fails, so the tamper is installed in a container started from the ID
#    itself and committed back to an image; `docker commit` prints the new image's ID, which is what every
#    later step runs. The tampering container runs writable for this one purpose and is removed before the
#    commit is used; nothing made in it, mounts included, is committed. The tampered files are scripts that
#    write a marker if they run; they are installed root-owned with mode 0555 at the canonical paths, so
#    they are executable and satisfy every immutability precondition, and only their digest is wrong. The
#    baked manifest is not touched: it still pins the register digests at those paths, under the default
#    production configuration.
mkdir -p "$work/derived"
printf '#!/bin/sh\ntouch /tmp/ran-s5cmd\n' > "$work/derived/tampered-s5cmd"
printf '#!/bin/sh\ntouch /tmp/ran-kubectl\n' > "$work/derived/tampered-kubectl"
chmod 0555 "$work/derived/tampered-s5cmd" "$work/derived/tampered-kubectl"
s5cmd_actual=$(sha256sum "$work/derived/tampered-s5cmd" | cut -d' ' -f1)
kubectl_actual=$(sha256sum "$work/derived/tampered-kubectl" | cut -d' ' -f1)
tamper_cid=$(docker run -d --network none --entrypoint /bin/sh "$image" -c 'sleep 600') || fail 'the tampering container could not be created from the inspected image ID'
docker cp "$work/derived/tampered-s5cmd" "$tamper_cid:/usr/local/bin/s5cmd" || fail 'the tampered s5cmd could not be installed in the tampering container'
docker cp "$work/derived/tampered-kubectl" "$tamper_cid:/usr/local/bin/kubectl" || fail 'the tampered kubectl could not be installed in the tampering container'
docker exec --user 0:0 "$tamper_cid" chown 0:0 /usr/local/bin/s5cmd /usr/local/bin/kubectl || fail 'the tampered binaries could not be made root-owned'
docker exec --user 0:0 "$tamper_cid" chmod 0555 /usr/local/bin/s5cmd /usr/local/bin/kubectl || fail 'the tampered binaries could not be made mode 0555'
derived_image=$(docker commit "$tamper_cid") || fail 'the tampering container could not be committed to a derived image'
docker rm -f "$tamper_cid" > /dev/null
test -n "$derived_image" || fail 'the derived image has no ID'
test "$derived_image" != "$image" || fail 'the derived image is the image under test, so no tamper was installed'
# The actual digests, read inside the derived container, are the tampered files' digests read on the host, and
# neither is the pin: expected and actual are three independently read values.
for name in s5cmd kubectl; do
  pin=$(eval "printf %s \"\${${name}_digest}\"")
  expected_actual=$(eval "printf %s \"\${${name}_actual}\"")
  test "$expected_actual" != "$pin" || fail "the tampered $name hashes to its pin $pin, so nothing was tampered"
  container_actual=$(image_run --entrypoint /bin/sh "$derived_image" -c "sha256sum /usr/local/bin/$name | cut -d' ' -f1")
  test "$container_actual" = "$expected_actual" || fail "/usr/local/bin/$name in the derived image hashes to $container_actual, the tampered file hashes to $expected_actual"
done
cp "$work/config.json" "$work/script/config.json"
# 5. Production `doctor` in the derived container, under the default configuration, refuses each tampered
#    binary by name with a digest mismatch, exits with its contract status 3, and never runs the refused
#    files: the marker check runs in the same container (its `/tmp` tmpfs), and a marker exits 9, distinct
#    from every status `doctor` itself returns. The refusal read here is the finding an operator reads.
status=0
doctor_refused=$(image_run "${creds[@]}" -v "$work/script:/script:ro" --entrypoint /bin/sh "$derived_image" -c '
/usr/local/bin/sentbase-recovery doctor --config /script/config.json > /tmp/doctor.json 2> /tmp/doctor.err
status=$?
cat /tmp/doctor.json
cat /tmp/doctor.err >&2
if test -e /tmp/ran-s5cmd; then echo "runner-image-test: /usr/local/bin/s5cmd executed and wrote /tmp/ran-s5cmd" >&2; exit 9; fi
if test -e /tmp/ran-kubectl; then echo "runner-image-test: /usr/local/bin/kubectl executed and wrote /tmp/ran-kubectl" >&2; exit 9; fi
exit "$status"
') || status=$?
printf '%s' "$doctor_refused" > "$work/doctor-refused.json"
test "$status" -ne 9 || fail 'a refused binary executed and wrote its marker in the doctor container'
test "$status" -ne 0 || fail 'doctor reported a refused binary and exited 0'
test "$status" = 3 || fail "doctor exited $status on a refused binary, and its contract is 3 when it reports a level-3 finding"
node - "$work/doctor-refused.json" "$s5cmd_digest" "$s5cmd_actual" "$kubectl_digest" "$kubectl_actual" <<'JS' || fail 'doctor did not report the tampered copies as refused by digest mismatch'
const [path, s5cmdPin, s5cmdActual, kubectlPin, kubectlActual] = process.argv.slice(2);
const report = JSON.parse(require("node:fs").readFileSync(path, "utf8"));
const refused = (report.findings ?? []).filter((finding) => finding.check === "binary-binding" && finding.level === 3);
for (const [name, pin, actual] of [["s5cmd", s5cmdPin, s5cmdActual], ["kubectl", kubectlPin, kubectlActual]]) {
  const finding = refused.find((item) => item.detail.includes(`${name} refused at /usr/local/bin/${name}`));
  if (finding === undefined) { console.error(`no refusal for ${name} at its installed path: ${JSON.stringify(report.findings ?? [])}`); process.exit(1); }
  const expected = `digest sha256:${actual} does not match the pin sha256:${pin}`;
  if (!finding.detail.includes(expected)) {
    console.error(`${name}: the refusal is not the digest mismatch naming both digests (actual ${actual}, pin ${pin}): ${finding.detail}`);
    process.exit(1);
  }
}
JS
# The derived image has done its work; the image under test is untouched (step 7 proves it again).
docker image rm "$derived_image" > /dev/null
derived_image=""

# 5b. The packaged CLI cannot select lab mode. The image bakes a root-owned read-only production marker
# beside the manifest, and an explicit lab selection under it is a terminal refusal at start-up: the CLI
# exits non-zero naming the marker, before any command runs (ChatGPT review round 2, P0/P2).
test "$(shell 'stat -c %u:%a /usr/local/lib/sentbase-recovery/production.json')" = "0:555" ||
  fail 'the production marker is not root-owned mode 0555'
status=0
lab_out=$(image_run -e SENTBASE_RECOVERY_MODE=lab "${creds[@]}" -v "$work/script:/script:ro" "$image" doctor --config /script/config.json 2>&1) || status=$?
test "$status" != 0 || fail 'doctor accepted lab mode inside the runner image and exited 0'
printf '%s' "$lab_out" | grep -q 'lab mode is not available in the sentbase runner image' ||
  fail "doctor did not refuse lab mode under the production marker: $lab_out"

# 5c. The manifest's own storage is held to the executables' contract. A derived image whose baked manifest
# is group-writable (root-owned, everything else intact) is refused by production `doctor` under the
# default configuration, naming the manifest path and the write bit (ChatGPT review round 2, P0).
manifest_cid=$(docker run -d --network none --entrypoint /bin/sh "$image" -c 'sleep 600') || fail 'the manifest-tampering container could not be created from the inspected image ID'
docker exec --user 0:0 "$manifest_cid" chmod 0664 /usr/local/lib/sentbase-recovery/baked-digests.json || fail 'the baked manifest could not be made group-writable in the tampering container'
manifest_image=$(docker commit "$manifest_cid") || fail 'the manifest-tampering container could not be committed to a derived image'
docker rm -f "$manifest_cid" > /dev/null
status=0
manifest_out=$(image_run "${creds[@]}" -v "$work/script:/script:ro" "$manifest_image" doctor --config /script/config.json 2>&1) || status=$?
docker image rm "$manifest_image" > /dev/null
test "$status" = 3 || fail "doctor exited $status on a group-writable manifest, and its contract is 3 when it reports a level-3 finding"
printf '%s' "$manifest_out" | grep -q '/usr/local/lib/sentbase-recovery/baked-digests.json' ||
  fail "doctor did not name the baked manifest path for the writable manifest: $manifest_out"
printf '%s' "$manifest_out" | grep -q 'writable by its group' ||
  fail "doctor did not refuse the manifest for its group-write bit: $manifest_out"

# 6. The image reaches an HTTPS host with the CA bundle it bakes and no extra certificate. An offline run cannot
#    reach a host, so it proves the bundle is there instead, and the report says which of the two it proved.
if [ "$network" = none ]; then
  test "$(shell 'test -s "$SSL_CERT_FILE" && grep -c "BEGIN CERTIFICATE" "$SSL_CERT_FILE"')" -gt 50 ||
    fail 'the image bakes no CA bundle'
else
  node_run -e '
const { get } = require("node:https");
get("https://dl.k8s.io/release/stable.txt", (res) => {
  let body = "";
  res.on("data", (chunk) => { body += chunk; });
  res.on("end", () => {
    if (res.statusCode !== 200 || !/^v\d+\.\d+\.\d+/.test(body.trim())) {
      console.error(`HTTPS from the image: ${res.statusCode} ${body.trim()}`);
      process.exit(1);
    }
    process.stdout.write(body.trim());
  });
}).on("error", (error) => { console.error(`HTTPS from the image: ${error.message}`); process.exit(1); });
' > /dev/null || fail 'the image cannot reach an HTTPS host with the CA bundle it bakes'
fi

# 7. The image is unchanged by the whole run: the installed binaries still hash to the register's digests and
#    still execute, so no step above was passing by having replaced what the image ships.
for name in s5cmd kubectl; do
  pin=$(eval "printf %s \"\${${name}_digest}\"")
  test "$(shell "sha256sum /usr/local/bin/$name | cut -d' ' -f1")" = "$pin" ||
    fail "/usr/local/bin/$name changed during the test"
done
shell 's5cmd version' | grep -qE '^v2\.3\.0' || fail 's5cmd does not execute'
shell 'kubectl version --client' | grep -q 'Client Version' || fail 'kubectl does not execute'

node - "$report" "$image" "$s5cmd_digest" "$kubectl_digest" "$network" <<'JS'
const { writeFileSync } = require("node:fs");
const [path, image, s5cmd, kubectl, network] = process.argv.slice(2);
writeFileSync(path, JSON.stringify({
  image,
  network,
  checks: [
    "identity",
    "installed-digests",
    "baked-manifest",
    "doctor-binds-default-config",
    "refuses-tampered-copies",
    "refused-binary-never-runs",
    "doctor-reports-refusal",
    "refuses-lab-selection",
    "manifest-storage-refused",
    network === "none" ? "ca-bundle" : "https",
    "image-intact",
  ],
  s5cmd,
  kubectl,
}, null, 2) + "\n");
JS
printf 'runner-image-test: %s binds s5cmd %s and kubectl %s in image mode, refuses tampered copies without running them (network: %s)\n' \
  "${image:0:19}" "${s5cmd_digest:0:12}" "${kubectl_digest:0:12}" "$network"
