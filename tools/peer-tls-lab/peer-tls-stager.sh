#!/bin/sh
# Peer TLS stager (ODB-RAFT-11j, spec §12.2 Staging).
#
# Runs as a restartable init container (native sidecar: restartPolicy Always)
# from the node image, as the pod's own non-root UID. It copies each complete
# source generation (tls.crt, tls.key, ca.crt) into a new directory of the
# memory-backed staging volume, pins the source while copying (it re-checks
# the source afterwards and discards on change), switches one pointer by
# atomic rename, and keeps at most two generations.
#
# The node container mounts the staging volume read-only and reads the three
# files through the `current` symlink the stager maintains HERE (a Secret
# volume cannot carry symlinks: the kubelet materializes Secret keys as
# regular files, so the projected layout is flat keys and this stager builds
# the generation directories and the `current` pointer itself). A startup
# probe ON THIS STAGER (native sidecar) holds the node container in
# PodInitializing until the first generation is published (the `published`
# marker file exists) — §12.2 Staging, review r2 P1-B.
#
# Two source shapes are supported (§12.3):
#
#   1. Secret volume (base manifest): flat keys tls.crt, tls.key, ca.crt at
#      the mount root. The kubelet switches the whole Secret atomically
#      through its own `..data` symlink; the stager detects a rotation by
#      the `..data` target changing (falling back to a content hash when
#      `..data` is absent) and derives a monotonically numbered generation
#      name (gen-0001, gen-0002, ... zero-padded so name sort is numeric).
#   2. Real-symlink layout (plain hosts, §12.3, and the lab's hostPath
#      mount): a `current` symlink pointing at a generation directory that
#      holds tls.crt, tls.key and ca.crt. The stager pins the pointed
#      generation while copying and re-checks the pointer afterwards.
#
# Usage:
#   peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]
#
#   SOURCE_DIR   the read-only source mount (Secret volume or symlink layout)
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

# ----- Source shape detection ---------------------------------------------

# Prints "pointer" when SOURCE_DIR carries a `current` symlink (real-symlink
# layout), "flat" when it carries the three files at its root (Secret
# volume), nothing otherwise.
source_shape() {
    if [ -L "$SOURCE_DIR/current" ]; then
        printf 'pointer'
        return 0
    fi
    complete=1
    for f in $FILES; do
        [ -f "$SOURCE_DIR/$f" ] || complete=0
    done
    if [ "$complete" = "1" ]; then
        printf 'flat'
        return 0
    fi
    return 1
}

# ----- Pointer layout (real symlinks, §12.3) --------------------------------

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

# ----- Flat layout (Kubernetes Secret volume) -------------------------------

# Identity of the currently projected Secret content: the kubelet's own
# atomic `..data` symlink target when present (it changes on every Secret
# update), otherwise a content hash of the three files. Prints one token.
flat_source_token() {
    if [ -L "$SOURCE_DIR/..data" ]; then
        readlink "$SOURCE_DIR/..data"
        return 0
    fi
    # No ..data (plain directory mount of flat files): hash the content.
    # cksum is POSIX and present in both busybox and coreutils.
    cksum "$SOURCE_DIR/tls.crt" "$SOURCE_DIR/tls.key" "$SOURCE_DIR/ca.crt" 2>/dev/null | cksum | cut -d' ' -f1
}

# The generation directory name for a flat source: the next monotonically
# increasing zero-padded number after the newest generation already staged
# (zero padding keeps name sort numeric, review P2-3; the sort is numeric
# on the suffix regardless of padding, review r2 P2-2). Prints the name.
next_generation_name() {
    newest=$(ls -1 "$STAGING_DIR" 2>/dev/null | grep '^gen-[0-9]*$' | sort -t- -k2 -n | tail -1 || true)
    if [ -z "$newest" ]; then
        printf 'gen-0001'
        return 0
    fi
    n=$(printf '%s' "$newest" | sed 's/^gen-0*//')
    n=$((n + 1))
    printf 'gen-%04d' "$n"
}

# ----- Copy and publish ------------------------------------------------------

# Copy one generation from a source directory into a UNIQUE temp directory of
# the staging volume (never into the final name: a failed or raced copy must
# not touch a directory the node may be reading, review P1-6). The caller
# moves the temp directory to its final name only after the source re-check.
# Prints the temp directory path on stdout; returns non-zero if any file is
# missing or unreadable.
copy_generation() {
    src=$1
    tmp="$STAGING_DIR/.tmp.$(basename "$src").$$"
    rm -rf "$tmp"
    mkdir -p "$tmp" || return 1
    for f in $FILES; do
        [ -f "$src/$f" ] || { rm -rf "$tmp"; return 1; }
        # install copies and sets the owner-only modes the node loaders
        # require (0400: the node refuses any group or other mode bit).
        install -m 0400 "$src/$f" "$tmp/$f" || { rm -rf "$tmp"; return 1; }
    done
    printf '%s' "$tmp"
}

# Atomically switch STAGING_DIR/current to point at generation `gen`.
# The rename of a temp symlink over `current` is the single atomic step
# (rename(2) replaces an existing symlink without a missing window).
switch_pointer() {
    gen=$1
    tmp="$STAGING_DIR/.current.tmp.$$"
    rm -f "$tmp"
    ln -s "$gen" "$tmp"
    mv -T "$tmp" "$STAGING_DIR/current"
}

# Remove generation directories beyond the two newest, always keeping the
# generation `current` points at. The sort is numeric on the generation
# suffix (review r2 P2-2): unpadded names (gen-9, gen-10) rank correctly
# even though the flat layout derives zero-padded names (gen-0001, ...).
prune_generations() {
    current_target=$(readlink "$STAGING_DIR/current" 2>/dev/null || true)
    all=$(ls -1 "$STAGING_DIR" | grep '^gen-[0-9]*$' | sort -t- -k2 -nr)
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

# Publish a staged temp directory under its final generation name and switch
# the pointer. If the final name already exists AND is the active generation,
# the content is identical (same source token) and nothing is redone; if it
# exists but is not active it is replaced (the source moved back to an older
# generation, which the retention keeps available).
publish_staged() {
    tmp=$1
    gen=$2
    final="$STAGING_DIR/$gen"
    if [ -d "$final" ]; then
        if [ "$(readlink "$STAGING_DIR/current" 2>/dev/null || true)" = "$gen" ]; then
            rm -rf "$tmp"
            return 0
        fi
        rm -rf "$final"
    fi
    mv -T "$tmp" "$final"
    switch_pointer "$gen"
    # Mark the first publication: the stager's own startup probe waits for
    # this marker (review r2 P1-B, §12.2).
    if [ ! -f "$STAGING_DIR/published" ]; then
        : > "$STAGING_DIR/published"
        log "first generation $gen published"
    else
        log "generation $gen published"
    fi
    prune_generations
    return 0
}

# ----- One staging attempt ----------------------------------------------------

# Stage the generation the source currently names. Pins the source before
# copying and re-checks it afterwards; a change during the copy discards the
# attempt (§12.1: one atomic source). Never deletes the active generation:
# only the unique temp directory is removed on failure (review P1-6).
stage_once() {
    shape=$(source_shape) || {
        log "no readable source yet"
        return 1
    }

    if [ "$shape" = "pointer" ]; then
        gen=$(source_generation) || {
            log "no readable source generation yet"
            return 1
        }
        log "staging generation $gen (pointer layout)"
        tmp=$(copy_generation "$SOURCE_DIR/$gen") || {
            log "generation $gen is incomplete; discarding"
            return 1
        }
        # Re-check the source pointer: if it moved during the copy, the copy
        # may mix two generations and must be discarded.
        gen_after=$(source_generation) || {
            log "source pointer unreadable after copy; discarding $gen"
            rm -rf "$tmp"
            return 1
        }
        if [ "$gen_after" != "$gen" ]; then
            log "source moved from $gen to $gen_after during copy; discarding"
            rm -rf "$tmp"
            return 1
        fi
        publish_staged "$tmp" "$gen"
        return $?
    fi

    # Flat layout (Secret volume): the kubelet projects the whole Secret
    # atomically through ..data; the token identifies the projected content.
    token=$(flat_source_token) || {
        log "flat source unreadable"
        return 1
    }
    [ -n "$token" ] || {
        log "flat source token empty"
        return 1
    }
    # Already staged this exact content? Compare against the active
    # generation's recorded token.
    if [ -f "$STAGING_DIR/.token" ] && [ "$(cat "$STAGING_DIR/.token")" = "$token" ]; then
        return 0
    fi
    gen=$(next_generation_name)
    log "staging flat source as $gen (token $token)"
    tmp=$(copy_generation "$SOURCE_DIR") || {
        log "flat source is incomplete; discarding"
        return 1
    }
    # Re-check the source token: if the Secret changed during the copy, the
    # copy may mix two versions and must be discarded.
    token_after=$(flat_source_token) || {
        log "flat source unreadable after copy; discarding $gen"
        rm -rf "$tmp"
        return 1
    }
    if [ "$token_after" != "$token" ]; then
        log "flat source changed during copy ($token -> $token_after); discarding $gen"
        rm -rf "$tmp"
        return 1
    fi
    if publish_staged "$tmp" "$gen"; then
        printf '%s' "$token" > "$STAGING_DIR/.token"
        return 0
    fi
    return 1
}

[ -n "$SOURCE_DIR" ] || fail "usage: peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]"
[ -n "$STAGING_DIR" ] || fail "usage: peer-tls-stager.sh SOURCE_DIR STAGING_DIR [--once]"
[ -d "$SOURCE_DIR" ] || fail "source directory $SOURCE_DIR does not exist"
mkdir -p "$STAGING_DIR"

if [ "$MODE" = "--once" ]; then
    # Init-container mode: try until the first generation is published,
    # then exit. The startup probe on THIS stager (native sidecar) reads
    # the same marker; the kubelet holds the node container in
    # PodInitializing until it passes (review r2 P1-B, §12.2).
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

# Watch mode (native sidecar): keep staging new generations as the source
# changes (CA overlap rotation, leaf renewal) so a rotation propagates into
# the pod's memory-backed staging volume without a pod restart (§12.2).
log "watching $SOURCE_DIR (poll ${POLL_SECS}s)"
while true; do
    stage_once || true
    sleep "$POLL_SECS"
done
