#!/bin/sh
# Admission scan (DESIGN-LOT-0.2.r2 §5.2). Runs on the host through `make admission-scan`:
# docker and curl execute on the host, while every Node/TS tool runs inside the pinned toolchain
# container (`docker run -i ... $TOOLCHAIN_IMAGE node_modules/.bin/tsx ...`).
#
# IMAGES=regex    restrict the scan to pins whose repository:tag matches
# RESCAN=1        rescan digests that already have evidence
# KEEP=1          keep the pulled image after the scan
set -eu

work="${ADMISSION_WORK:-$(pwd)}"
toolchain_image="${TOOLCHAIN_IMAGE:?TOOLCHAIN_IMAGE is required}"
evidence="$work/admission/evidence/images"
artifact_evidence="$work/admission/evidence/artifacts"
inspect_rel="tmp/ci/admission-scan"
inspect_dir="$work/$inspect_rel"
mkdir -p "$evidence" "$artifact_evidence" "$inspect_dir"

current_container=""
current_image=""
cleanup_container() {
  if [ -n "$current_container" ]; then
    docker rm -v "$current_container" >/dev/null 2>&1 || true
    current_container=""
  fi
  if [ -n "$current_image" ] && [ "${KEEP:-0}" != "1" ]; then
    docker rmi --force "$current_image" >/dev/null 2>&1 || true
    current_image=""
  fi
}
trap cleanup_container EXIT INT TERM

run_tool() {
  docker run --rm --init -i --user "$(id -u):$(id -g)" \
    -v "$work:/workspace" -w /workspace -e HOME=/tmp \
    -e IMAGES -e RESCAN -e KEEP -e ADMISSION_WORK=/workspace \
    "$toolchain_image" node_modules/.bin/tsx "$@"
}

run_tool tools/admission/pins.ts --list-images >"$inspect_dir/pins.txt"

scanned=0
skipped=0
while read -r repository digest <&3; do
  [ -n "$repository" ] || continue
  hex=${digest#sha256:}
  if [ -f "$evidence/$hex.json" ] && [ "${RESCAN:-0}" != "1" ]; then
    skipped=$((skipped + 1))
    continue
  fi
  printf 'scan %s@%s\n' "$repository" "$digest"
  current_image="$repository@$digest"
  docker pull --platform linux/amd64 --quiet "$repository@$digest" </dev/null >/dev/null
  docker image inspect "$repository@$digest" </dev/null >"$inspect_dir/inspect.json"
  docker buildx imagetools inspect --raw "$repository@$digest" </dev/null >"$inspect_dir/index.json" 2>/dev/null || : >"$inspect_dir/index.json"
  docker buildx imagetools inspect --format '{{json .SBOM}}' "$repository@$digest" </dev/null >"$inspect_dir/sbom.json" 2>/dev/null || : >"$inspect_dir/sbom.json"
  current_container=$(docker create --platform linux/amd64 --pull=never --network none "$repository@$digest" /__inventory_only </dev/null)
  export_status_file="$inspect_dir/export.status"
  rm -f "$export_status_file"
  (
    docker export "$current_container" </dev/null
    printf '%s' "$?" >"$export_status_file"
  ) | run_tool tools/admission/scan.ts --image-stdin "$digest" "$inspect_rel/inspect.json" --index "$inspect_rel/index.json" --attestation "$inspect_rel/sbom.json" >/dev/null
  export_status=$(cat "$export_status_file" 2>/dev/null || printf '1')
  if [ "$export_status" != "0" ]; then
    exit "$export_status"
  fi
  docker rm -v "$current_container" </dev/null >/dev/null
  current_container=""
  if [ "${KEEP:-0}" != "1" ]; then
    docker rmi --force "$repository@$digest" </dev/null >/dev/null 2>&1 || true
  fi
  current_image=""
  scanned=$((scanned + 1))
done 3<"$inspect_dir/pins.txt"

printf 'images scanned: %s, already present: %s\n' "$scanned" "$skipped"

# URL artifacts: the three YAML manifests and the k3d binary, verified against their pinned sha256.
run_tool tools/admission/pins.ts --list-artifacts </dev/null >"$inspect_dir/artifacts.txt"

while read -r kind key expected_sha url <&3; do
  [ -n "$kind" ] || continue
  if [ -f "$artifact_evidence/$expected_sha.json" ] && [ "${RESCAN:-0}" != "1" ]; then
    continue
  fi
  file="$inspect_dir/$key.download"
  curl -fsSL --retry 3 --output "$file" "$url" </dev/null
  run_tool tools/admission/scan.ts --artifact "$url" "$kind" "$expected_sha" "$inspect_rel/$key.download" </dev/null
done 3<"$inspect_dir/artifacts.txt"
