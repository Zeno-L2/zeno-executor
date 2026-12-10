#!/bin/sh
# Exits 0 only when the go-zenon checkout is at the commit go.mod pins,
# with no modified tracked file and no untracked file the Go toolchain
# could compile, so a build never compiles go-zenon code that differs
# from the pinned commit.
#
# usage: scripts/check-go-zenon.sh [--pin | <go-zenon dir>]
#
# --pin prints the pinned 40-hex commit and checks nothing else. With no
# argument the checkout is ../../zenon-network/go-zenon, the directory
# go.mod's replace names.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
gomod=$here/../go.mod

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY
unset GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_CEILING_DIRECTORIES GIT_COMMON_DIR

mod_fail() {
  echo "go.mod: $1" >&2
  exit 1
}

mod=github\\.com/zenon-network/go-zenon
comments=$(grep -E '^// go-zenon-commit: [0-9a-f]{40}$' "$gomod" || true)
requires=$(grep -E "^[[:space:]]+$mod v0\\.0\\.0-[0-9]{14}-[0-9a-f]{12}\$" "$gomod" || true)
arrows=$(grep -F '=>' "$gomod" || true)

[ -n "$comments" ] && [ "$(printf '%s\n' "$comments" | wc -l)" -eq 1 ] ||
  mod_fail "need exactly one '// go-zenon-commit: <40 hex>' line"
[ -n "$requires" ] && [ "$(printf '%s\n' "$requires" | wc -l)" -eq 1 ] ||
  mod_fail "need exactly one go-zenon require line with a v0.0.0-<14 digits>-<12 hex> version"
[ "$arrows" = "replace github.com/zenon-network/go-zenon => ../../zenon-network/go-zenon" ] ||
  mod_fail "the only line with '=>' must be 'replace github.com/zenon-network/go-zenon => ../../zenon-network/go-zenon'"
[ ! -e "$here/../vendor" ] ||
  mod_fail "a vendor directory exists: Go would build go-zenon from it"

pin=${comments#// go-zenon-commit: }
pseudo=$(printf '%s\n' "$requires" | sed -E 's/^[[:space:]]+[^ ]+ //')
pin_ts=$(printf '%s\n' "$pseudo" | sed -E 's/^v0\.0\.0-([0-9]{14})-.*/\1/')
pin_short=${pseudo##*-}
[ "$pin_short" = "$(printf '%s' "$pin" | cut -c1-12)" ] ||
  mod_fail "the require version names $pin_short but the go-zenon-commit comment names $pin"

if [ "$#" -eq 1 ] && [ "$1" = "--pin" ]; then
  printf '%s\n' "$pin"
  exit 0
fi

case $# in
  0) dir=$here/../../../zenon-network/go-zenon ;;
  1)
    case $1 in
      -*)
        echo "usage: $0 [--pin | <go-zenon dir>]" >&2
        exit 2
        ;;
    esac
    dir=$1
    ;;
  *)
    echo "usage: $0 [--pin | <go-zenon dir>]" >&2
    exit 2
    ;;
esac

g() {
  git --no-replace-objects -C "$dir" -c core.fsmonitor=false "$@"
}

fail() {
  echo "go-zenon $dir: $1" >&2
  exit 1
}

prefix=$(g rev-parse --show-prefix 2>/dev/null) ||
  fail "not a git work tree"
[ -z "$prefix" ] || fail "not the top of a git work tree (inside $prefix)"

head=$(g rev-parse HEAD)
if [ "$head" != "$pin" ]; then
  head_ts=$(TZ=UTC g log -1 --format=%cd --date=format-local:%Y%m%d%H%M%S HEAD)
  fail "HEAD is $head, go.mod pins $pin
to build against HEAD, set these go.mod lines:
// go-zenon-commit: $head
	github.com/zenon-network/go-zenon v0.0.0-$head_ts-$(printf '%s' "$head" | cut -c1-12)"
fi

ts=$(TZ=UTC g log -1 --format=%cd --date=format-local:%Y%m%d%H%M%S HEAD)
[ "$ts" = "$pin_ts" ] ||
  fail "the pseudo-version timestamp is $pin_ts but the commit's is $ts: expected v0.0.0-$ts-$pin_short"

listed=$(g ls-files -v)
flagged=$(printf '%s\n' "$listed" | grep -v '^H ' || true)
[ -z "$flagged" ] ||
  fail "tracked files flagged assume-unchanged or skip-worktree:
$flagged"

changed=$(g status --porcelain --untracked-files=no)
[ -z "$changed" ] ||
  fail "modified tracked files:
$changed"

tmp=$(mktemp "${TMPDIR:-/tmp}/check-go-zenon.XXXXXX")
trap 'rm -f "$tmp" "$tmp.raw" "$tmp.lines" "$tmp.want" "$tmp.names" "$tmp.hashes"' EXIT

# git status trusts the stat cache and applies clean filters, so compare
# every tracked file's raw content with its blob in HEAD.
g ls-tree -r -z HEAD > "$tmp.raw"
tr '\000' '\n' < "$tmp.raw" > "$tmp.lines"
# Submodules and symlinks have no file content to compare. hash-object
# reads a path starting with a double quote as C-quoted, so it would
# hash a different file.
unsupported=$(grep -E '^(160000|120000) |^[0-9]+ [a-z]+ [0-9a-f]+[[:space:]]"' "$tmp.lines" || true)
[ -z "$unsupported" ] ||
  fail "tracked submodules, symlinks or paths starting with a quote are not supported:
$unsupported"
sed -E 's/^[0-9]+ [a-z]+ ([0-9a-f]+)[[:space:]].*/\1/' "$tmp.lines" > "$tmp.want"
sed -E 's/^[0-9]+ [a-z]+ [0-9a-f]+[[:space:]]//' "$tmp.lines" > "$tmp.names"
g hash-object --no-filters --stdin-paths < "$tmp.names" > "$tmp.hashes" 2>/dev/null ||
  fail "cannot read every tracked file"
if ! cmp -s "$tmp.want" "$tmp.hashes"; then
  differ=$(
    while IFS= read -r path <&3 && IFS= read -r want <&4 && IFS= read -r got <&5; do
      [ "$want" = "$got" ] || printf '%s\n' "$path"
    done 3< "$tmp.names" 4< "$tmp.want" 5< "$tmp.hashes"
  )
  fail "tracked files whose content differs from HEAD:
$differ"
fi

g ls-files -z --others --exclude='.*' > "$tmp"
untracked=$(tr '\000' '\n' < "$tmp" |
  grep -E '(^|/)(go\.mod|go\.work)$|\.(go|c|cc|cpp|cxx|h|hh|hpp|hxx|m|s|S|sx|f|F|for|f90|swig|swigcxx|syso)$' || true)
[ -z "$untracked" ] ||
  fail "untracked files the Go toolchain could compile:
$untracked"

echo "ok: go-zenon $dir is at $head ($pseudo)"
