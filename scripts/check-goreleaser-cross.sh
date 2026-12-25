#!/usr/bin/env bash
# Compare a new goreleaser-cross image with the one it replaces, and with the
# goreleaser and Go it should hold.
#
# Usage: scripts/check-goreleaser-cross.sh OLD NEW
#
# OLD and NEW are <tag>@<digest>, as GOLANG_CROSS_VERSION in
# .github/workflows/release.yml has them. The checks are:
#
#   - the new tag points at the pinned digest
#   - goreleaser is the one in the goreleaser image of the same version
#   - Go is the one go.dev distributes
#   - the layers with the C toolchains, the configuration and entrypoint.sh
#     are unchanged
#
# The last fails on a change that can be legitimate, such as a new osxcross. A
# person has to look at it. Nothing else in the layers after osxcross is
# checked: the apt packages, cosign and docker-buildx, or a file there that
# replaces one of a toolchain layer. Only linux/amd64, the platform the release
# runs on, is checked.

set -euo pipefail

if [ $# -ne 2 ]; then
    echo "usage: $0 OLD NEW" >&2
    exit 2
fi

repo=docker.io/goreleaser/goreleaser-cross
old=$1
new=$2

if [[ ! $new =~ ^(v([0-9.]+)(-[0-9]+)?-(v[0-9.]+))@(sha256:[0-9a-f]{64})$ ]]; then
    echo "unexpected image version: $new" >&2
    exit 1
fi
tag=${BASH_REMATCH[1]}
go_version=${BASH_REMATCH[2]}
goreleaser_version=${BASH_REMATCH[4]}
digest=${BASH_REMATCH[5]}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

failed=0
check() {
    local what=$1
    shift
    if "$@"; then
        echo "ok: $what"
    else
        echo "NG: $what"
        failed=1
    fi
}

# extract IMAGE PATH DEST copies a path out of an image without running it.
extract() {
    local id
    id=$(docker create -q --platform linux/amd64 "$1")
    docker cp -q "$id:$2" "$3"
    docker rm "$id" >/dev/null
}

# image_config REF prints the image configuration, and the layers up to the
# last one that installs a C toolchain. That one copies osxcross.
image_config() {
    docker buildx imagetools inspect --format '{{json .Image}}' "$repo:$1" |
        jq -S '.["linux/amd64"] |
            ([.history[] | select(.empty_layer | not) | .created_by] |
                map(contains("COPY /usr/local/osxcross ")) | index(true)) as $last |
            if $last == null then error("no osxcross layer") else . end |
            {config: (.config | del(.Labels)), toolchains: .rootfs.diff_ids[:$last + 1]}'
}

tag_digest=$(docker buildx imagetools inspect --format '{{json .Manifest}}' "$repo:$tag" | jq -r .digest)
check "$tag points at the pinned digest" [ "$tag_digest" = "$digest" ]

image_config "$old" >"$tmp/old.json"
image_config "$new" >"$tmp/new.json"
check "the toolchain layers and the configuration are unchanged" \
    diff "$tmp/old.json" "$tmp/new.json"

extract "$repo:$old" /entrypoint.sh "$tmp/old-entrypoint.sh"
extract "$repo:$new" /entrypoint.sh "$tmp/new-entrypoint.sh"
check "entrypoint.sh is unchanged" \
    diff "$tmp/old-entrypoint.sh" "$tmp/new-entrypoint.sh"

extract "docker.io/goreleaser/goreleaser:$goreleaser_version" /usr/bin/goreleaser "$tmp/goreleaser"
extract "$repo:$new" /usr/bin/goreleaser "$tmp/new-goreleaser"
check "goreleaser is that of goreleaser/goreleaser:$goreleaser_version" \
    cmp "$tmp/goreleaser" "$tmp/new-goreleaser"

mkdir "$tmp/godev"
curl -fsSL "https://go.dev/dl/go$go_version.linux-amd64.tar.gz" | tar -xz -C "$tmp/godev"
extract "$repo:$new" /usr/local/go "$tmp/new-go"
check "Go is go$go_version from go.dev" diff -r "$tmp/godev/go" "$tmp/new-go"

exit "$failed"
