#!/usr/bin/env bash
# Proves, in a scratch go-zenon repository, that check-go-zenon.sh
# passes the pinned commit with a clean tree and refuses every other
# input.
#
# usage: scripts/check-go-zenon-test.sh
set -euo pipefail

src="$(cd "$(dirname "$0")" && pwd)/check-go-zenon.sh"

scratch="$(mktemp -d "${TMPDIR:-/tmp}/check-go-zenon.XXXXXX")"
trap 'rm -rf "$scratch"' EXIT
mkdir -p "$scratch/exec/scripts"
cp "$src" "$scratch/exec/scripts/check-go-zenon.sh"
gate="$scratch/exec/scripts/check-go-zenon.sh"
gz="$scratch/gz"

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
g() { git -C "$gz" -c user.name=t -c user.email=t@example.invalid "$@"; }

mkdir "$gz"
g init -q -b main
printf 'build/\n' > "$gz/.gitignore"
printf 'package a\n' > "$gz/a.go"
mkdir "$gz/docs"
g add .gitignore a.go
GIT_COMMITTER_DATE='2026-01-01T00:00:00Z' g commit -q -m A
other="$(g rev-parse HEAD)"
printf 'package a // b\n' > "$gz/a.go"
printf 'notes\n' > "$gz/notes.txt"
g add a.go notes.txt
GIT_COMMITTER_DATE='2026-02-03T04:05:06Z' g commit -q -m B
pin="$(g rev-parse HEAD)"
pin_ts=20260203040506
pseudo="v0.0.0-${pin_ts}-${pin:0:12}"

# write_gomod <commit> <pseudo-version> <replace-target>
write_gomod() {
  {
    printf 'module example.invalid/exec\n\ngo 1.26.0\n\nrequire (\n'
    printf '\tgithub.com/zenon-network/go-zenon %s\n)\n\n' "$2"
    [[ -z "$1" ]] || printf '// go-zenon-commit: %s\n' "$1"
    printf 'replace github.com/zenon-network/go-zenon => %s\n' "$3"
  } > "$scratch/exec/go.mod"
}
good_replace=../../zenon-network/go-zenon
write_gomod "$pin" "$pseudo" "$good_replace"

# expect <name> <want-exit> <args...>
expect() {
  local name="$1" want="$2" got=0
  shift 2
  "$gate" "$@" >/dev/null 2>&1 || got=$?
  if [[ "$got" -ne "$want" ]]; then
    echo "FAIL ${name}: want exit ${want}, got ${got}" >&2
    exit 1
  fi
  echo "ok   ${name}: exit ${got}"
}

expect "pin names HEAD, clean tree" 0 "$gz"
if [[ "$("$gate" --pin)" != "$pin" ]]; then
  echo "FAIL --pin does not print the full hash" >&2
  exit 1
fi
expect "--pin" 0 --pin

g checkout -q --detach "$other"
expect "HEAD at the other commit" 1 "$gz"
g checkout -q --detach "$pin"

printf 'package a // c\n' > "$gz/a.go"
expect "tracked file modified" 1 "$gz"
g add a.go
expect "change staged only" 1 "$gz"
g reset -q --hard "$pin"

mkdir -p "$gz/pkg" "$gz/build" "$gz/sub"
printf 'package pkg\n' > "$gz/pkg/x.go"
expect "untracked pkg/x.go" 1 "$gz"
rm -r "$gz/pkg"
printf 'package build\n' > "$gz/build/x.go"
expect "ignored build/x.go" 1 "$gz"
rm -r "$gz/build"
printf 'module sub\n' > "$gz/sub/go.mod"
expect "untracked nested sub/go.mod" 1 "$gz"
rm -r "$gz/sub"

printf 'draft\n' > "$gz/docs/x.md"
expect "untracked docs/x.md" 0 "$gz"
rm "$gz/docs/x.md"
mkdir "$gz/.pipeline"
printf 'package p\n' > "$gz/.pipeline/x.go"
expect "untracked .pipeline/x.go" 0 "$gz"
rm -r "$gz/.pipeline"

write_gomod "$pin" "v0.0.0-20260203040507-${pin:0:12}" "$good_replace"
expect "wrong timestamp in the pseudo-version" 1 "$gz"
write_gomod "$pin" "v0.0.0-${pin_ts}-${other:0:12}" "$good_replace"
expect "pseudo-version hash differs from the comment" 1 "$gz"
write_gomod "" "$pseudo" "$good_replace"
expect "no comment line" 1 "$gz"
expect "no comment line, --pin" 1 --pin
write_gomod "$pin" "$pseudo" "$scratch/gz"
expect "replace points at another directory" 1 "$gz"
write_gomod "$pin" "$pseudo" "$good_replace"
printf 'replace (\n\tgithub.com/zenon-network/go-zenon => ../../elsewhere/go-zenon\n)\n' >> "$scratch/exec/go.mod"
expect "block-form replace to another directory" 1 "$gz"
write_gomod "$pin" "$pseudo" "$good_replace"
sed -i.bak 's#^replace \(.*\)$#replace (\n\t\1\n)#' "$scratch/exec/go.mod"
rm "$scratch/exec/go.mod.bak"
expect "block-form replace to the pinned directory" 1 "$gz"
write_gomod "$pin" "$pseudo" "$good_replace"
sed -i.bak 's#^replace \(.*\)$#replace github.com/zenon-network/go-zenon => "../../zenon network/go-zenon"#' "$scratch/exec/go.mod"
rm "$scratch/exec/go.mod.bak"
expect "quoted replace path with a space" 1 "$gz"
write_gomod "$pin" "$pseudo" "$good_replace"
printf 'replace example.invalid/other => ../other\n' >> "$scratch/exec/go.mod"
expect "second replace for an unrelated module" 1 "$gz"
write_gomod "$pin" "$pseudo" "$good_replace"
mkdir "$scratch/exec/vendor"
printf '# example.invalid/other v1.0.0\n' > "$scratch/exec/vendor/modules.txt"
expect "vendor directory in the executor" 1 "$gz"
rm -r "$scratch/exec/vendor"

# A repository whose HEAD is the pin, while the directory checked is at
# the other commit.
git clone -q "$gz" "$scratch/pinned"
git -C "$scratch/pinned" checkout -q --detach "$pin"
g checkout -q --detach "$other"
got=0
GIT_DIR="$scratch/pinned/.git" "$gate" "$gz" >/dev/null 2>&1 || got=$?
if [[ "$got" -ne 1 ]]; then
  echo "FAIL GIT_DIR set to a repository at the pin: want exit 1, got ${got}" >&2
  exit 1
fi
echo "ok   GIT_DIR set to a repository at the pin: exit ${got}"
g checkout -q --detach "$pin"

mkdir -p "$scratch/outer/inner"
git -C "$scratch/outer" init -q -b main
expect "plain directory inside a git repository" 1 "$scratch/outer/inner"
expect "two arguments" 2 "$gz" extra
expect "argument -x" 2 -x

g update-index --assume-unchanged notes.txt
printf 'edited\n' >> "$gz/notes.txt"
expect "assume-unchanged file edited" 1 "$gz"
g update-index --no-assume-unchanged notes.txt
g checkout -q -- notes.txt
g update-index --skip-worktree notes.txt
printf 'edited\n' >> "$gz/notes.txt"
expect "skip-worktree file edited" 1 "$gz"
g update-index --no-skip-worktree notes.txt
g checkout -q -- notes.txt

# A clean filter hides an edit from git status. The edit keeps the
# file's size.
g config filter.hide.clean "cat >/dev/null; printf 'notes\\n'"
printf 'notes.txt filter=hide\n' > "$gz/.git/info/attributes"
printf 'nxtes\n' > "$gz/notes.txt"
if [[ -n "$(g status --porcelain --untracked-files=no)" ]]; then
  echo "FAIL the clean filter does not hide the edit from git status" >&2
  exit 1
fi
expect "same-size edit hidden by a clean filter" 1 "$gz"
# That git status can record the edited file as clean in the index. Without
# the file, checkout has to write it again.
rm "$gz/.git/info/attributes" "$gz/notes.txt"
g checkout -q -- notes.txt
expect "clean again after the filter case" 0 "$gz"

# probe_repo <name> <want-exit> <setup command>: a one-commit repository
# pinned by its own go.mod.
probe_repo() {
  local name="$1" want="$2" repo="$scratch/probe" c ts
  rm -rf "$repo"
  mkdir "$repo"
  git -C "$repo" init -q -b main
  printf 'package a\n' > "$repo/a.go"
  (cd "$repo" && eval "$3")
  git -C "$repo" add -A
  GIT_COMMITTER_DATE='2026-03-01T00:00:00Z' git -C "$repo" -c user.name=t -c user.email=t@example.invalid commit -q -m P
  c="$(git -C "$repo" rev-parse HEAD)"
  ts=20260301000000
  write_gomod "$c" "v0.0.0-${ts}-${c:0:12}" "$good_replace"
  expect "$name" "$want" "$repo"
  write_gomod "$pin" "$pseudo" "$good_replace"
}
probe_repo "plain tracked files" 0 'printf x > b.txt'
probe_repo "tracked symlink" 1 'ln -s a.go link'
probe_repo "tracked path starting with a quote" 1 'printf x > "\"q.txt"'

# The replace ref gives HEAD's tree the other commit's content, and the
# work tree matches it, so only --no-replace-objects exposes the change.
g replace "$pin" "$other"
git -C "$gz" -c user.name=t -c user.email=t@example.invalid \
  --no-replace-objects checkout -q --detach "$pin"
printf 'package a\n' > "$gz/a.go"
rm "$gz/notes.txt"
expect "replace ref substitutes the pin" 1 "$gz"
g replace -d "$pin" >/dev/null
g checkout -q -f --detach "$pin"
expect "clean again after the replace ref is removed" 0 "$gz"
