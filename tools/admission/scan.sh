#!/bin/sh
# Admission scan (DESIGN-LOT-0.2.r2 §5.2). Runs on the host inside the toolchain container through
# `make admission-scan`; every docker command lives here, never in Node.
#
# IMAGES=regex    restrict the scan to pins whose repository:tag matches
# RESCAN=1        rescan digests that already have evidence
# KEEP=1          keep the pulled image after the scan
set -eu

work="${ADMISSION_WORK:-/workspace}"
evidence="$work/admission/evidence/images"
inspect_dir="$work/tmp/ci/admission-scan"
mkdir -p "$evidence" "$inspect_dir"

node -e '
const fs = require("node:fs");
const pins = JSON.parse(fs.readFileSync("tools/cnpg-lab/versions.json", "utf8"));
const rows = pins.images.map((i) => ({ repository: i.repository, tag: i.tag, digest: i.digest }));
rows.push({ repository: pins.legacy.k3s.repository, tag: pins.legacy.k3s.tag, digest: pins.legacy.k3s.digest });
const filter = process.env.IMAGES ? new RegExp(process.env.IMAGES) : null;
const seen = new Set();
for (const row of rows) {
  const ref = `${row.repository}:${row.tag}`;
  if (filter && !filter.test(ref)) continue;
  if (seen.has(row.digest)) continue;
  seen.add(row.digest);
  process.stdout.write(`${row.repository} ${row.digest}\n`);
}
' >"$inspect_dir/pins.txt"

scanned=0
skipped=0
while read -r repository digest; do
  hex=${digest#sha256:}
  if [ -f "$evidence/$hex.json" ] && [ "${RESCAN:-0}" != "1" ]; then
    skipped=$((skipped + 1))
    continue
  fi
  printf 'scan %s@%s\n' "$repository" "$digest"
  docker pull --platform linux/amd64 --quiet "$repository@$digest" >/dev/null
  docker image inspect --format '{{json .}}' "$repository@$digest" >"$inspect_dir/inspect.json"
  id=$(docker create --platform linux/amd64 --pull=never --network none "$repository@$digest")
  docker export "$id" | node_modules/.bin/tsx tools/admission/scan.ts --image-stdin "$digest" "$inspect_dir/inspect.json" >/dev/null
  docker rm -v "$id" >/dev/null
  if [ "${KEEP:-0}" != "1" ]; then
    docker rmi --force "$repository@$digest" >/dev/null 2>&1 || true
  fi
  scanned=$((scanned + 1))
done <"$inspect_dir/pins.txt"

printf 'images scanned: %s, already present: %s\n' "$scanned" "$skipped"

# URL artifacts: the three YAML manifests and the k3d binary.
node -e '
const pins = JSON.parse(require("node:fs").readFileSync("tools/cnpg-lab/versions.json", "utf8"));
for (const key of ["operator", "plugin", "certManager"]) process.stdout.write(`manifest ${key} ${pins[key].url}\n`);
process.stdout.write(`binary k3d ${pins.k3d.url}\n`);
' >"$inspect_dir/artifacts.txt"

while read -r kind key url; do
  file="$inspect_dir/$key.download"
  curl -fsSL --retry 3 --output "$file" "$url"
  case "$kind" in
    manifest) node_modules/.bin/tsx tools/admission/scan.ts --artifact "$url" k8s-manifest "$file" ;;
    binary) node_modules/.bin/tsx tools/admission/scan.ts --artifact "$url" binary "$file" ;;
  esac
done <"$inspect_dir/artifacts.txt"
