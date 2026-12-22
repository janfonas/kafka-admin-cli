#!/usr/bin/env bash
set -euo pipefail

# This test uses the disposable runner's real OS credential store.
[[ ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
if [[ $RUNNER_OS == Linux ]]; then
  mkdir -p "$HOME/.local/share/keyrings"
  echo synthetic | gnome-keyring-daemon --unlock
fi

name="ci-discovery-$GITHUB_RUN_ID"
./kac.exe login --profile "$name" --brokers unused.invalid:9093 --username alice --password synthetic
trap './kac.exe logout --profile "$name"' EXIT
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
trap - EXIT
remaining=$(./kac.exe profile list)
[[ $remaining != *"$name"* ]]
