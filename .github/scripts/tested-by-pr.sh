#!/usr/bin/env bash
# Has a pull request's ci run tested exactly the files of this commit of main?
#
#   tested-by-pr.sh SHA      exit 0: yes, nothing is left to test. Anything else: run everything.
#
# Yes means all of: the commit came from a pull request of this repository (not a fork, whose run could
# be of a changed workflow), the pull request's head has the same tree as the commit, the commit's parent
# is in the head's history (so the merge that ci tested was the head itself), and the last ci run on that
# head passed. Every ci run of a pull request runs every job. A question GitHub does not answer is a no.
set -euo pipefail

sha=$1
repo=$GITHUB_REPOSITORY

read -r tree parent parents < <(gh api "repos/$repo/commits/$sha" --jq '"\(.commit.tree.sha) \(.parents[0].sha) \(.parents | length)"')
[ "$parents" = 1 ] || { echo "$sha is not a squashed pull request"; exit 1; }

heads=$(gh api "repos/$repo/commits/$sha/pulls" --jq \
  ".[] | select(.merge_commit_sha == \"$sha\" and .base.ref == \"main\" and .head.repo.full_name == \"$repo\") | \"\(.number) \(.head.sha)\"")
[ -n "$heads" ] || { echo "no pull request of this repository was merged as $sha"; exit 1; }

while read -r number head; do
  head_tree=$(gh api "repos/$repo/commits/$head" --jq .commit.tree.sha)
  [ "$head_tree" = "$tree" ] || { echo "#$number: its head $head has other files"; continue; }
  behind=$(gh api "repos/$repo/compare/$parent...$head" --jq .behind_by)
  [ "$behind" = 0 ] || { echo "#$number: it was tested on an older main"; continue; }
  result=$(gh api "repos/$repo/actions/workflows/ci.yml/runs?head_sha=$head&event=pull_request&per_page=1" \
    --jq '.workflow_runs[0].conclusion // "none"')
  [ "$result" = success ] || { echo "#$number: its ci run ended with: $result"; continue; }
  echo "#$number has tested exactly these files (tree $tree)"
  exit 0
done <<< "$heads"
exit 1
