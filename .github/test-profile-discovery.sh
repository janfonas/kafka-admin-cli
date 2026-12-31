#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --local-macos ]]; then
  # HOME alone cannot isolate the macOS login keychain.
  if [[ $(uname -s) != Darwin || $(id -un) != kac-test ]]; then
    echo 'Run from the repository root in a dedicated macOS account named kac-test.' >&2
    exit 1
  fi
  RUNNER_TEMP=$(mktemp -d)
  trap 'rm -rf "$RUNNER_TEMP"' EXIT
  go build -o "$RUNNER_TEMP/kac.exe" .
  cd "$RUNNER_TEMP"
  export HOME="$RUNNER_TEMP"
  RUNNER_OS=macOS
  GITHUB_RUN_ID=$(uuidgen)
else
  [[ ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
fi
if [[ $RUNNER_OS == Linux ]]; then
  mkdir -p "$HOME/.local/share/keyrings"
  echo synthetic | gnome-keyring-daemon --unlock
fi

cleanup() {
  if [[ ${logged_in:-} == yes ]]; then
    ./kac.exe logout --profile "$name" || echo 'Test profile cleanup failed' >&2
  fi
  if [[ ${1:-} == --local-macos ]]; then
    rm -rf "$RUNNER_TEMP"
  fi
}
trap 'cleanup "$@"' EXIT
name="ci-discovery-$GITHUB_RUN_ID"
./kac.exe login --profile "$name" --brokers unused.invalid:9093 --username alice --password synthetic
logged_in=yes
mv "$HOME/.kac/profiles.json" "$RUNNER_TEMP/tracked-profiles.json"

# Discover before switching: neither the active file nor tracking can supply the name.
listing=$(./kac.exe profile list)
[[ $listing == *"$name"* && $listing == *unused.invalid:9093* && $listing != *synthetic* ]]
matches=$(./kac.exe __complete profile switch ci-disc)
[[ $matches == "$name"$'\t'unused.invalid:9093* ]]
flags=$(./kac.exe __complete --profile ci-disc)
[[ $flags == "$name"$'\n'* ]]
./kac.exe profile switch "$name"
active=$(./kac.exe profile list)
grep -Eq "^\\*[[:space:]]+$name[[:space:]]" <<< "$active"
./kac.exe logout --profile "$name"
logged_in=no
remaining=$(./kac.exe profile list)
[[ $remaining != *"$name"* ]]
