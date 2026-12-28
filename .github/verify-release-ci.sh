#!/usr/bin/env bash
set -euo pipefail

api() { gh api "repos/$GITHUB_REPOSITORY/$1"; }
fail() { echo "$1" >&2; exit 1; }

mac='profile-discovery (macos-latest)'
[[ $(git rev-parse HEAD) == "$GITHUB_SHA" ]] || fail 'Checkout does not match the release commit.'
runs='actions/workflows/ci.yml/runs'
main=$(api "$runs?branch=main&event=push&head_sha=$GITHUB_SHA&per_page=1" |
  jq -er --arg sha "$GITHUB_SHA" '.workflow_runs[0] | select(.head_sha == $sha and .status == "completed")') ||
  fail 'Wait for main push CI on the tagged commit to finish.'
echo "Main CI: $(jq -r .html_url <<< "$main")"
case $(jq -r .conclusion <<< "$main") in
  success) exit 0 ;;
  failure) ;;
  *) fail 'Main CI did not complete successfully.' ;;
esac

# Fail closed on missing jobs, other failures, or any macOS job that started.
jobs=$(api "actions/runs/$(jq -r .id <<< "$main")/jobs?per_page=100")
mac_id=$(jq -er --arg mac "$mac" '
  select(.total_count == (.jobs | length)) | .jobs |
  select(([.[] | select(.conclusion == "success") | .name] | sort) ==
    (["test (1.26.12)", "test (1.27.5)", "release-build",
      "profile-discovery (ubuntu-latest)", "profile-discovery (windows-latest)"] | sort)) |
  map(select(.conclusion != "success")) | select(length == 1) | .[0] |
  select(.name == $mac and .conclusion == "cancelled" and .runner_id == 0 and (.steps | length) == 0) | .id
' <<< "$jobs") || fail 'Main CI did not pass all other checks or the macOS test started.'
api "check-runs/$mac_id/annotations" | jq -e 'any(.[]; .message == "The job was not acquired by Runner of type hosted even after multiple attempts")' >/dev/null ||
  fail 'No confirmed GitHub runner allocation failure.'

# The PR may have tested a synthetic merge commit. Compare its recorded tree,
# not just the PR head SHA, against the checked-out release tree.
head=$(api "commits/$GITHUB_SHA/pulls" | jq -er --arg sha "$GITHUB_SHA" --arg repo "$GITHUB_REPOSITORY" '
  map(select(.merged_at and .merge_commit_sha == $sha and .base.ref == "main" and .head.repo.full_name == $repo)) |
  select(length == 1) | .[0].head.sha') || fail 'No matching merged same-repository PR.'
pr=$(api "$runs?event=pull_request&head_sha=$head&per_page=1" | jq -er '.workflow_runs[0] | select(.conclusion == "success") | .id') ||
  fail 'No successful PR CI run.'
check=$(api "actions/runs/$pr/jobs?per_page=100" | jq -er --arg mac "$mac" '
  .jobs[] | select(.name == $mac and .conclusion == "success") | .id')
tree=$(git rev-parse 'HEAD^{tree}')
api "check-runs/$check/annotations" | jq -e --arg tree "$tree" 'any(.[]; .message == ("macOS profile discovery passed for tree " + $tree))' >/dev/null ||
  fail 'No successful PR Keychain test for this exact Git tree.'
echo "Verified identical tree $tree with macOS check $check in PR CI $pr."
