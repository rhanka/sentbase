#!/bin/bash
set -euo pipefail
umask 077

mode=${1:?"usage: h6-launch.sh <mode> <detach:0|1>"}
detach=${2:-0}
run_id=${H6_RUN_ID:?"H6_RUN_ID is required"}
expected_node_version=${H6_EXPECTED_NODE_VERSION:?"H6_EXPECTED_NODE_VERSION is required from the Make target"}
if [[ "$mode" != "stop" ]]; then
  : "${KUBECONFIG:?KUBECONFIG is required except for stop}"
fi
if [[ ! "$run_id" =~ ^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$ ]]; then
  echo "H6_RUN_ID must be a DNS-safe lowercase run identifier" >&2
  exit 2
fi
case "$mode" in
  preflight|provision|clock-rate|clock-watch|soak|soak-watch|suspend-watch|owner-action|status|stop|cleanup) ;;
  *)
    echo "unknown H6 mode: $mode" >&2
    exit 2
    ;;
esac
case "$detach" in
  0|1) ;;
  *)
    echo "detach must be 0 or 1" >&2
    exit 2
    ;;
esac
case "$mode" in
  clock-rate|clock-watch|soak|soak-watch|suspend-watch)
    if [[ "$detach" != "1" ]]; then
      echo "$mode requires H6_DETACH=1 so the active-trial lease covers execution" >&2
      exit 2
    fi
    ;;
esac

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repo_root=$(cd -- "$script_dir/../.." && pwd -P)
script="$script_dir/h6-lab.mjs"
run_dir="$repo_root/tmp/peer-tls-lab/h6/$run_id"
launch_lock="$run_dir/.launch.lock"
active_lease="$repo_root/tmp/peer-tls-lab/h6/.active.lock"
paths=("$repo_root/tmp" "$repo_root/tmp/peer-tls-lab" "$repo_root/tmp/peer-tls-lab/h6" "$run_dir")
for path in "${paths[@]}"; do
  if [[ -L "$path" ]]; then
    echo "refusing symlinked H6 path: $path" >&2
    exit 2
  fi
done
mkdir -p "$run_dir"
for path in "${paths[@]}"; do
  if [[ -L "$path" || ! -d "$path" ]]; then
    echo "refusing invalid H6 path: $path" >&2
    exit 2
  fi
done
if [[ "$(cd -- "$run_dir" && pwd -P)" != "$run_dir" ]]; then
  echo "H6 run directory escapes the canonical worktree: $run_dir" >&2
  exit 2
fi

env_args=(
  "PATH=$PATH"
  "HOME=${HOME:-/tmp}"
  "LANG=${LANG:-C}"
)
if [[ -n "${KUBECONFIG:-}" ]]; then
  env_args+=("KUBECONFIG=$KUBECONFIG")
fi
while IFS= read -r name; do
  env_args+=("$name=${!name}")
done < <(compgen -e H6_)
node_args=(--conditions=@sentropic/source --import tsx "$script" "$mode")

if [[ "${H6_LAUNCH_SCRUBBED_PID:-}" != "$$" ]]; then
  exec /usr/bin/env -i "${env_args[@]}" H6_LAUNCH_SCRUBBED_PID=$$ /bin/bash "$script_dir/h6-launch.sh" "$mode" "$detach"
fi
node_executable=$(type -P node) || {
  echo "the exact pinned host Node runtime is required: ${expected_node_version}" >&2
  exit 2
}
actual_node_version=$("$node_executable" --version) || exit 2
if [[ "$actual_node_version" != "$expected_node_version" ]]; then
  echo "host Node ${actual_node_version} does not match required ${expected_node_version}" >&2
  exit 2
fi

if [[ "$detach" == "0" ]]; then
  case "$mode" in
    stop)
      exec env -i "${env_args[@]}" node "$script_dir/h6-stop.mjs" "$run_id" "$run_dir"
      ;;
    status)
      exec env -i "${env_args[@]}" node "${node_args[@]}"
      ;;
    clock-rate|clock-watch|soak|soak-watch|suspend-watch)
      echo "long H6 modes cannot run in the foreground" >&2
      exit 2
      ;;
  esac
  if ! mkdir "$launch_lock"; then
    echo "another H6 launch or stop holds $launch_lock" >&2
    exit 2
  fi
  trap 'rmdir "$launch_lock" 2>/dev/null || true' EXIT
  if [[ -e "$active_lease" || -L "$active_lease" ]]; then
    if [[ "$mode" == "cleanup" && -f "$active_lease/run-id" && "$(cat "$active_lease/run-id" 2>/dev/null)" == "$run_id" ]]; then
      : # Same-run recovery still has to prove group exit in h6-common.mjs before cleanup.
    else
      echo "an H6 collector holds $active_lease; status and stop remain available" >&2
      exit 2
    fi
  fi
  env -i "${env_args[@]}" node "${node_args[@]}"
  exit $?
fi

case "$mode" in
  clock-rate|clock-watch|soak|soak-watch|suspend-watch) ;;
  *)
    echo "$mode does not support detached launch" >&2
    exit 2
    ;;
esac
if ! command -v setsid >/dev/null 2>&1; then
  echo "detached H6 launch requires setsid on Linux" >&2
  exit 2
fi

log="$run_dir/$mode.log"
pid_file="$run_dir/$mode.pid"
exit_file="$run_dir/$mode.exit"
if ! mkdir "$launch_lock"; then
  echo "another H6 launch or stop holds $launch_lock" >&2
  exit 2
fi
lease_owned_by_parent=0
setsid_attempted=0
owner_token=$(cat /proc/sys/kernel/random/uuid)
release_lease() {
  local lease=$1
  local expected_token=$2
  if [[ -e "$pid_file" || -L "$pid_file" || -e "$lease/pid" || -L "$lease/pid" ]]; then
    return 0
  fi
  if [[ -z "$expected_token" || ! -f "$lease/token" ]] ||
      [[ "$(cat "$lease/token" 2>/dev/null)" != "$expected_token" ]]; then
    return 0
  fi
  rm -f "$lease/run-id" "$lease/mode" "$lease/run-dir" "$lease/token" "$lease/pid"
  rmdir "$lease" 2>/dev/null || true
}
cleanup_parent() {
  rmdir "$launch_lock" 2>/dev/null || true
  if [[ "$lease_owned_by_parent" == "1" && "$setsid_attempted" == "0" ]]; then
    release_lease "$active_lease" "$owner_token"
  fi
}
trap cleanup_parent EXIT

# Repeat every existence check after acquiring the launch lock.
for artifact in "$log" "$pid_file" "$exit_file"; do
  if [[ -e "$artifact" || -L "$artifact" ]]; then
    echo "detached $mode already has an artifact at $artifact; use a fresh H6_RUN_ID" >&2
    exit 2
  fi
done
if ! mkdir "$active_lease"; then
  echo "another H6 collector holds $active_lease; one heavy trial at a time" >&2
  exit 2
fi
lease_owned_by_parent=1
printf '%s\n' "$run_id" >"$active_lease/run-id"
printf '%s\n' "$mode" >"$active_lease/mode"
printf '%s' "$run_dir" >"$active_lease/run-dir"
printf '%s\n' "$owner_token" >"$active_lease/token"
setsid_attempted=1
if ! command setsid -f /usr/bin/env -i "${env_args[@]}" /bin/bash -c '
  set +e
  set -u
  active_lease=$1
  pid_file=$2
  exit_file=$3
  owner_token=$4
  shift 4
  stopping=0
  term_sent=0
  child=""
  lease_valid() {
    [[ -f "$active_lease/token" && "$(cat "$active_lease/token" 2>/dev/null)" == "$owner_token" ]]
  }
  send_term() {
    if [[ "$term_sent" == "0" && -n "$child" ]]; then
      term_sent=1
      kill -TERM "$child" 2>/dev/null || true
    fi
  }
  forward_term() {
    stopping=1
    send_term
  }
  trap forward_term TERM INT
  if ! lease_valid; then
    exit 1
  fi
  temporary="${pid_file}.tmp.$$"
  if [[ -e "$temporary" || -L "$temporary" ]]; then
    exit 1
  fi
  if ! (set -o noclobber; echo $$ >"$temporary"); then
    exit 1
  fi
  if ! lease_valid; then
    rm -f "$temporary"
    exit 1
  fi
  if ! ln "$temporary" "$pid_file" 2>/dev/null; then
    rm -f "$temporary"
    exit 1
  fi
  rm -f "$temporary"
  if ! lease_valid; then
    exit 1
  fi
  if ! (set -o noclobber; printf '%s\n' "$$" >"$active_lease/pid"); then
    exit 1
  fi
  if [[ "$stopping" == "1" ]]; then
    exit 143
  fi
  if ! lease_valid; then
    exit 1
  fi
  "$@" &
  child=$!
  if [[ "$stopping" == "1" ]]; then
    send_term
  fi
  while true; do
    wait "$child"
    rc=$?
    if ! kill -0 "$child" 2>/dev/null; then
      break
    fi
  done
  if ! (set -o noclobber; printf "%s\n" "$rc" >"$exit_file"); then
    exit 125
  fi
  exit "$rc"
' /bin/bash "$active_lease" "$pid_file" "$exit_file" "$owner_token" \
  node "${node_args[@]}" \
  </dev/null >>"$log" 2>&1; then
  lease_owned_by_parent=0
  echo "detached $mode could not be launched; lease retained for verified recovery; see $log" >&2
  exit 1
fi
lease_owned_by_parent=0

for _ in {1..50}; do
  [[ -s "$pid_file" && -s "$active_lease/pid" ]] && break
  sleep 0.1
done
if [[ ! -s "$pid_file" || ! -s "$active_lease/pid" ]]; then
  echo "detached $mode did not publish its PID; see $log" >&2
  exit 1
fi
pid=$(cat "$pid_file")
if [[ ! "$pid" =~ ^[0-9]+$ ]] || ! kill -0 "$pid" 2>/dev/null; then
  echo "detached $mode published an invalid or dead PID; see $log" >&2
  exit 1
fi
printf 'H6 %s started (PID only, not evidence): pid=%s log=%s exit=%s runDir=%s\n' \
  "$mode" "$pid" "$log" "$exit_file" "$run_dir"
