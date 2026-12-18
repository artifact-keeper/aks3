#!/usr/bin/env bash
#
# aks3: S3-compatible object storage server
# Copyright (C) 2026 aks3 contributors
# SPDX-License-Identifier: AGPL-3.0-only
#
# Keeps one pull request open that moves the pinned compiler to the latest
# stable Rust.
#
# rust-toolchain.toml pins a concrete version on purpose (its header says why),
# and Dependabot does not watch that file. Left alone, the pin only moves when
# somebody remembers. This script is what remembers: it reads the current
# stable release, and when that is newer than the pin it rewrites every place
# the version is named and opens a pull request for it. The pull request is the
# start of the bump, not the end of it. CI on it shows what the new clippy
# wants, and those fixes are pushed to the same branch by hand.
#
# One branch, one pull request:
#
#   - No newer stable: nothing happens.
#   - An open pull request already names this version: nothing happens, so any
#     lint fixes pushed to it are left alone.
#   - An open pull request names an older version: a commit moving it to the
#     newer one goes on top of the branch. Nothing is force-pushed over work
#     somebody has already added.
#   - No open pull request: the branch is reset to the base branch, rewritten,
#     and a pull request is opened.
#
# The channel is written as MAJOR.MINOR ("1.100"), matching the existing pin:
# rustup resolves that to the newest patch release, so a point release needs no
# pull request of its own.
#
# Usage:
#
#   rust-toolchain-bump.sh            check, rewrite, push, open or update
#   rust-toolchain-bump.sh --dry-run  check and rewrite the working tree only
#
# Environment:
#
#   GH_TOKEN      token that pushes and opens the pull request. It has to be
#                 something other than the workflow's GITHUB_TOKEN, or the
#                 pull request will not trigger CI. Not needed with --dry-run.
#   REPO          owner/name, defaulting to GITHUB_REPOSITORY.
#   BASE          base branch, default main.
#   BRANCH        the one branch this script writes, default
#                 chore/rust-toolchain-auto-bump.
#   STABLE_TOML   path to a local copy of channel-rust-stable.toml, read
#                 instead of the network. For testing.

set -euo pipefail

DRY_RUN=""
if [ "${1:-}" = "--dry-run" ]; then
  DRY_RUN=1
elif [ $# -gt 0 ]; then
  echo "usage: $0 [--dry-run]" >&2
  exit 2
fi

BASE="${BASE:-main}"
BRANCH="${BRANCH:-chore/rust-toolchain-auto-bump}"
MANIFEST_URL="https://static.rust-lang.org/dist/channel-rust-stable.toml"

# Every file that names the compiler version. rust-toolchain.toml is what cargo
# obeys; the workflow inputs exist because dtolnay/rust-toolchain cannot read
# that file (ci.yml says why both are needed); the README tells a reader which
# version the build expects.
WORKFLOWS=(.github/workflows/ci.yml .github/workflows/nightly.yml)

log() { printf '%s\n' "$*" >&2; }

# 1.100.1 -> 1.100. Anything else is a manifest this script does not
# understand, and stopping is safer than writing it into four files.
latest_channel() {
  local manifest version
  if [ -n "${STABLE_TOML:-}" ]; then
    manifest=$(cat "$STABLE_TOML")
  else
    manifest=$(curl --proto '=https' --tlsv1.2 -sSf --retry 5 "$MANIFEST_URL")
  fi
  # The [pkg.rust] table's version line: version = "1.100.1 (20ddd0171 2026-11-25)"
  version=$(printf '%s\n' "$manifest" \
    | awk '/^\[pkg\.rust\]$/ { inpkg = 1; next } /^\[/ { inpkg = 0 } inpkg && /^version = / { print; exit }' \
    | sed -E 's/^version = "([0-9]+\.[0-9]+\.[0-9]+) .*/\1/')
  if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    log "could not read a stable version from the manifest (got '$version')"
    return 1
  fi
  printf '%s\n' "${version%.*}"
}

current_channel() {
  local channel
  channel=$(sed -nE 's/^channel = "([^"]+)"$/\1/p' rust-toolchain.toml)
  if ! [[ "$channel" =~ ^[0-9]+\.[0-9]+$ ]]; then
    log "rust-toolchain.toml channel '$channel' is not MAJOR.MINOR; not touching it"
    return 1
  fi
  printf '%s\n' "$channel"
}

# True when $1 is a strictly newer MAJOR.MINOR than $2.
newer() {
  local a_major=${1%%.*} a_minor=${1#*.} b_major=${2%%.*} b_minor=${2#*.}
  [ "$a_major" -gt "$b_major" ] || { [ "$a_major" -eq "$b_major" ] && [ "$a_minor" -gt "$b_minor" ]; }
}

# Rewrites the version everywhere it is named. Fails if any file that is
# expected to name it no longer does, so a renamed workflow or a reworded README
# is a red run rather than a bump that silently misses one of them.
rewrite() {
  local to=$1 f
  sed -i.bak -E "s/^channel = \"[0-9]+\.[0-9]+\"$/channel = \"$to\"/" rust-toolchain.toml
  grep -q "^channel = \"$to\"$" rust-toolchain.toml || { log "rust-toolchain.toml was not rewritten"; return 1; }
  for f in "${WORKFLOWS[@]}"; do
    sed -i.bak -E "s/toolchain: \"[0-9]+\.[0-9]+\"/toolchain: \"$to\"/g" "$f"
    grep -q "toolchain: \"$to\"" "$f" || { log "$f names no toolchain input to rewrite"; return 1; }
  done
  sed -i.bak -E "s/pins the compiler to [0-9]+\.[0-9]+,/pins the compiler to $to,/" README.md
  grep -q "pins the compiler to $to," README.md || { log "README.md no longer names the pinned compiler"; return 1; }
  rm -f rust-toolchain.toml.bak README.md.bak
  for f in "${WORKFLOWS[@]}"; do rm -f "$f.bak"; done
}

pr_body() {
  local from=$1 to=$2
  cat <<EOF
## Why

Rust $to is the current stable release, and rust-toolchain.toml pins $from.
Dependabot does not watch the toolchain pin, so this pull request is opened by
the rust-toolchain-bump workflow instead.

## What

Moves the pinned channel from $from to $to in rust-toolchain.toml, the
\`toolchain:\` inputs in ci.yml and nightly.yml, and the README. The workspace
\`rust-version\` floor is not touched.

## Before merging

The pin exists because pedantic clippy gains lints with every release. If CI is
red here, the new compiler wants lint or rustfmt fixes: push them to this
branch. The workflow will not force-push over them, and if a newer stable
appears first it adds its commit on top.

Automated by .github/workflows/rust-toolchain-bump.yml.
EOF
}

main() {
  local latest current
  latest=$(latest_channel)
  current=$(current_channel)
  log "pinned: $current, latest stable: $latest"

  if ! newer "$latest" "$current"; then
    log "nothing to do"
    return 0
  fi

  if [ -n "$DRY_RUN" ]; then
    rewrite "$latest"
    log "dry run: rewrote the working tree to $latest; no commit, push or pull request"
    git --no-pager diff --stat
    return 0
  fi

  : "${GH_TOKEN:?GH_TOKEN is required outside --dry-run}"
  local repo=${REPO:-${GITHUB_REPOSITORY:?REPO or GITHUB_REPOSITORY is required}}
  local pr branch_channel
  pr=$(gh pr list --repo "$repo" --head "$BRANCH" --base "$BASE" --state open \
    --json number --jq '.[0].number // empty')

  if [ -n "$pr" ]; then
    git fetch --no-tags origin "$BRANCH"
    git checkout -B "$BRANCH" FETCH_HEAD
    branch_channel=$(current_channel)
    if ! newer "$latest" "$branch_channel"; then
      log "pull request #$pr already moves the pin to $branch_channel; leaving it alone"
      return 0
    fi
    rewrite "$latest"
    git commit -am "chore: bump the pinned toolchain to Rust $latest"
    git push origin "HEAD:refs/heads/$BRANCH"
    gh pr edit "$pr" --repo "$repo" \
      --title "chore: bump the pinned toolchain to Rust $latest" \
      --body "$(pr_body "$current" "$latest")"
    log "updated pull request #$pr to $latest"
  else
    git checkout -B "$BRANCH" "origin/$BASE"
    rewrite "$latest"
    git commit -am "chore: bump the pinned toolchain to Rust $latest"
    # The branch may survive from a pull request that was closed or merged.
    # Nothing on it is wanted any more, so it is replaced outright.
    git push --force origin "HEAD:refs/heads/$BRANCH"
    gh pr create --repo "$repo" --base "$BASE" --head "$BRANCH" \
      --title "chore: bump the pinned toolchain to Rust $latest" \
      --body "$(pr_body "$current" "$latest")"
  fi
}

main
