#!/usr/bin/env bash
# Negative control for supply-chain.yml (issue #131): run each check against a
# deliberately bad crate and require it to fail for the expected reason. If a
# check passes here, its green on Queso's own dependencies means nothing.
#
# Covers advisories (cargo audit and cargo deny) and licenses, using the
# repo's real deny.toml. Bans and sources have no control here.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
config=$here/../../deny.toml
crate=$(mktemp -d)
trap 'rm -rf "$crate"' EXIT
mkdir "$crate/src"
touch "$crate/src/lib.rs"
cp "$here/known-bad/Cargo.toml.fixture" "$crate/Cargo.toml"
cp "$here/known-bad/Cargo.lock.fixture" "$crate/Cargo.lock"
cd "$crate"

# expect_failure <name> <text the output must contain> <command...>
expect_failure() {
  local name=$1 reason=$2 output
  shift 2
  if output=$("$@" 2>&1); then
    echo "::error::$name passed on a known-bad crate"
    exit 1
  fi
  if ! grep -qF "$reason" <<<"$output"; then
    echo "::error::$name failed on the known-bad crate, but not with '$reason'"
    echo "$output"
    exit 1
  fi
  echo "ok: $name rejects the known-bad crate ($reason)"
}

expect_failure "cargo audit" "RUSTSEC-2020-0071" cargo audit
expect_failure "cargo deny advisories" "RUSTSEC-2020-0071" \
  cargo deny --config "$config" check advisories
expect_failure "cargo deny licenses" "GPL-3.0-only" \
  cargo deny --config "$config" check licenses
