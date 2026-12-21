#!/bin/sh
# Peer TLS stager (ODB-RAFT-11j, spec §12.2 Staging).
#
# Runs as a restartable init container (or sidecar) from the node image, as
# the pod's own non-root UID. It copies each complete mounted generation
# (tls.crt, tls.key, ca.crt) from the Secret volume into a new directory of
# the memory-backed staging volume, pins the source generation while copying
# (it re-checks the source pointer afterwards and discards on change),
# switches one pointer by atomic rename, and keeps at most two generations.
#
# The node container mounts the staging volume read-only and reads the three
# files through the `current` symlink. A startup probe on the node container
# holds it until this stager has published the first generation (the
# `published` marker file exists).
#
# Usage:
#   peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]
#
#   SOURCE_DIR   the read-only Secret mount; must contain a `current`
#                symlink pointing at a generation directory that holds
#                tls.crt, tls.key and ca.crt
#   STAGING_DIR  the memory-backed writable volume; the stager creates
#                generation directories and the `current` symlink here
#   --once       stage the current generation once and exit (init container
#                mode); without it the stager keeps watching for rotations
#
# Environment:
#   PEER_TLS_STAGER_POLL_SECS  poll interval in watch mode (default 5)

set -eu

SOURCE_DIR=$1
STAGING_DIR=$2
MODE=${3:-}
POLL_SECS=${PEER_TLS_STAGER_POLL_SECS:-5}

# The three files of one generation (§6.1: one atomic source, one pointer).
FILES="tls.crt tls.key ca.crt"

log() {
    echo "peer-tls-stager: $*" >&2
}

fail() {
    log "ERROR: $*"
    exit 1
}

# Resolve the source `current` pointer to a generation directory name.
# Prints the generation directory name (not the full path) on stdout.
source_generation() {
    # readlink gives the raw target; it must be a plain directory name
    # inside SOURCE_DIR (no absolute path, no `..`).
    target=$(readlink "$SOURCE_DIR/current") || return 1
    case "$target" in
        /*|*..*) return 1 ;;
        "") return 1 ;;
    esac
    [ -d "$SOURCE_DIR/$target" ] || return 1
    printf '%s' "$target"
}

# Copy one generation from SOURCE_DIR/gen to STAGING_DIR/gen with the
# owner-only modes the node loaders require (0400 for the key, 0400 for
# the cert and CA as well: the node refuses any group or other mode bit).
# Returns non-zero if any file is missing or unreadable.
copy_generation() {
    gen=$1
    src="$SOURCE_DIR/$gen"
    dst="$STAGING_DIR/$gen"
    [ -d "$src" ] || return 1
    mkdir -p "$dst"
    for f in $FILES; do
        [ -f "$src/$f" ] || return 1
        # install copies and sets the mode atomically enough for our
        # purpose: the destination is a fresh directory no reader knows yet.
        install -m 0400 "$src/$f" "$dst/$f" || return 1
    done
    return 0
}

# Atomically switch STAGING_DIR/current to point at generation `gen`.
# The rename of a temp symlink over `current` is the single atomic step.
switch_pointer() {
    gen=$1
    tmp="$STAGING_DIR/.current.tmp.$$"
    rm -f "$tmp"
    ln -s "$gen" "$tmp"
    mv -T "$tmp" "$STAGING_DIR/current"
}

# Remove generation directories beyond the two newest, always keeping the
# generation `current` points at. The result is at most two generations:
# the current one plus the newest other one.
prune_generations() {
    current_target=$(readlink "$STAGING_DIR/current" 2>/dev/null || true)
    # All generation directories, newest first by name sort (generation
    # names are monotonically increasing by construction).
    all=$(ls -1 "$STAGING_DIR" | grep -v '^current$' | grep -v '^published$' | grep -v '^\.' | sort -r)
    keep=""
    count=0
    for name in $all; do
        if [ "$name" = "$current_target" ]; then
            keep="$keep $name"
            continue
        fi
        count=$((count + 1))
        if [ $count -le 1 ]; then
            # One non-current generation is kept alongside current.
            keep="$keep $name"
        fi
    done
    # If current is empty (no pointer yet), keep the two newest.
    if [ -z "$current_target" ]; then
        keep=$(printf '%s\n' $all | head -2)
    fi
    for dir in "$STAGING_DIR"/*/; do
        name=$(basename "$dir")
        case "$name" in
            current|published) continue ;;
        esac
        case " $keep " in
            *" $name "*) continue ;;
        esac
        rm -rf "$dir"
        log "pruned old generation $name"
    done
}

# Stage the generation the source pointer currently names. Pins the source
# generation before copying and re-checks it afterwards; a change during
# the copy discards the attempt (§12.1: one atomic source).
stage_once() {
    gen=$(source_generation) || {
        log "no readable source generation yet"
        return 1
    }
    log "staging generation $gen"
    if ! copy_generation "$gen"; then
        log "generation $gen is incomplete; discarding"
        rm -rf "$STAGING_DIR/$gen"
        return 1
    fi
    # Re-check the source pointer: if it moved during the copy, the copy
    # may mix two generations and must be discarded.
    gen_after=$(source_generation) || {
        log "source pointer unreadable after copy; discarding $gen"
        rm -rf "$STAGING_DIR/$gen"
        return 1
    }
    if [ "$gen_after" != "$gen" ]; then
        log "source moved from $gen to $gen_after during copy; discarding"
        rm -rf "$STAGING_DIR/$gen"
        return 1
    fi
    switch_pointer "$gen"
    # Mark the first publication: the node startup probe waits for this.
    if [ ! -f "$STAGING_DIR/published" ]; then
        : > "$STAGING_DIR/published"
        log "first generation $gen published"
    else
        log "generation $gen published"
    fi
    prune_generations
    return 0
}

[ -n "$SOURCE_DIR" ] || fail "usage: peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]"
[ -n "$STAGING_DIR" ] || fail "usage: peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]"
[ -d "$SOURCE_DIR" ] || fail "source directory $SOURCE_DIR does not exist"
mkdir -p "$STAGING_DIR"

if [ "$MODE" = "--once" ]; then
    # Init-container mode: try until the first generation is published,
    # then exit. The startup probe on the node container reads the same
    # marker, so the node cannot start before the first publication.
    # PEER_TLS_STAGER_MAX_ATTEMPTS bounds the wait (default 60, one per
    # second); tests lower it to keep the failure path fast.
    max_attempts=${PEER_TLS_STAGER_MAX_ATTEMPTS:-60}
    attempts=0
    while [ $attempts -lt "$max_attempts" ]; do
        if stage_once; then
            exit 0
        fi
        attempts=$((attempts + 1))
        sleep 1
    done
    fail "no complete source generation appeared within ${max_attempts}s"
fi

# Watch mode (sidecar): keep staging new generations as the source
# pointer moves (CA overlap rotation, leaf renewal).
log "watching $SOURCE_DIR (poll ${POLL_SECS}s)"
last_staged=""
while true; do
    gen=$(source_generation 2>/dev/null || true)
    if [ -n "$gen" ] && [ "$gen" != "$last_staged" ]; then
        if stage_once; then
            last_staged=$gen
        fi
    fi
    sleep "$POLL_SECS"
done
