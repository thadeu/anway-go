#!/bin/sh
# release.sh makes a release: it bumps the version files, closes the
# Unreleased section of CHANGELOG.md (when there is one), makes the commit
# "release: X.Y.Z" and the tag vX.Y.Z, then asks before it pushes.
#
#   scripts/release.sh patch|minor|major|X.Y.Z [--dry-run] [--yes]
#
# make tag patch (or minor, major) calls it. .github/workflows/tag.yml calls it
# with --yes when CI is green on main and a commit subject since the last tag
# starts with tag(patch):, tag(minor):, tag(major): or tag(X.Y.Z):.
#
# The server and all its children share one version number (see the CLAUDE.md
# of thadeu/anway). SERVER_VERSION (the server that the tests use) is not
# changed here: change it in the same commit as the server it needs.

set -eu

cd "$(dirname "$0")/.."

# The files that hold the version of this repo, one version string each.
VERSION_FILES=""

bump="${1:-}"
dry=""
yes=""

[ $# -gt 0 ] && shift

for arg in "$@"; do
  case "$arg" in
    --dry-run) dry=1 ;;
    --yes | -y) yes=1 ;;
  esac
done

# fail stops the release. A dry run only warns and goes on.
fail() {
  echo "release: $1" >&2

  [ -n "$dry" ] || exit 1
}

case "$bump" in
  patch | minor | major | [0-9]*.[0-9]*.[0-9]* | v[0-9]*.[0-9]*.[0-9]*) ;;
  *)
    echo "usage: make tag patch|minor|major|X.Y.Z" >&2
    exit 2
    ;;
esac

branch="$(git rev-parse --abbrev-ref HEAD)"

if [ "$branch" != "main" ]; then
  fail "you are on $branch, not main."
fi

if [ -n "$(git status --porcelain)" ]; then
  fail "the working tree is not clean."
fi

git fetch --quiet --tags origin main

if ! git merge-base --is-ancestor origin/main HEAD; then
  fail "origin/main has commits that main does not have. Pull first."
fi

last="$(git tag --list 'v*' --sort=-v:refname | head -n 1)"
last="${last:-v0.0.0}"

current="${last#v}"
major="$(echo "$current" | cut -d. -f1)"
minor="$(echo "$current" | cut -d. -f2)"
patch="$(echo "$current" | cut -d. -f3)"

case "$bump" in
  major) next="$((major + 1)).0.0" ;;
  minor) next="$major.$((minor + 1)).0" ;;
  patch) next="$major.$minor.$((patch + 1))" ;;
  *) next="${bump#v}" ;;
esac

today="$(date +%Y-%m-%d)"

echo "release: $last -> v$next"

if git rev-parse --quiet --verify "refs/tags/v$next" >/dev/null; then
  fail "the tag v$next already exists."
fi

if [ -n "$dry" ]; then
  echo "release: dry run, nothing written."

  exit 0
fi

if [ -f CHANGELOG.md ] && grep -q '^## \[Unreleased\]' CHANGELOG.md; then
  awk -v ver="$next" -v today="$today" '
    /^## \[Unreleased\]/ && !done { print; print ""; print "## [" ver "] - " today; done = 1; next }
    { print }
  ' CHANGELOG.md > CHANGELOG.md.tmp

  mv CHANGELOG.md.tmp CHANGELOG.md
  git add CHANGELOG.md
fi

for file in $VERSION_FILES; do
  sed -E "s/(\"version\": \"|^[[:space:]]*VERSION = ['\"])[0-9]+\.[0-9]+\.[0-9]+/\1$next/" "$file" > "$file.tmp"
  mv "$file.tmp" "$file"
  git add "$file"
done

if git diff --cached --quiet; then
  git commit --quiet --allow-empty -m "release: $next"
else
  git --no-pager diff --cached --stat
  git commit --quiet -m "release: $next"
fi

git tag "v$next"

echo "release: made the commit and the tag v$next."

if [ -n "$yes" ]; then
  answer=y
else
  printf "Push main and v%s to origin? [y/N] " "$next"
  read -r answer
fi

if [ "$answer" = "y" ] || [ "$answer" = "Y" ]; then
  git push --quiet origin main
  git push --quiet origin "v$next"

  echo "release: pushed v$next."

  exit 0
fi

echo "release: not pushed. To push: git push origin main && git push origin v$next"
echo "release: to undo: git tag -d v$next && git reset --hard HEAD~1"
