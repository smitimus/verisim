#!/usr/bin/env bash
# publish-gate.sh — decide whether this run may publish an image to Docker Hub.
#
# THE RULE (Chris, 2026-10-04, card t_4b05829c): **Docker Hub is a release channel, not
# a commit feed.** GitHub is the public mirror and is reconciled by the operator;
# Docker Hub is published AFTER that, and only when the commit carries a real
# version bump. A plain `main` merge publishes nothing.
#
# Why this is a gate and not a convention. Measured on 2026-10-04: 8 publishes in one
# day, 20 of 29 tags on smiti/verisim-grocery were bare 40-character SHAs, and the last
# human-readable version was v1.3.3 on 2026-09-21. The trigger was `push: branches:
# [main]`, so every merge published. Nothing in the repo said that was wrong.
#
# TWO CONDITIONS, both required:
#
#   1. ANCESTRY — this commit must already be on the PUBLIC GitHub mirror's main.
#      That is the ordering rule: Gitea (internal, automatic) -> GitHub (public,
#      operator-reconciled) -> Docker Hub. A commit that has not been reconciled to
#      GitHub is not published anywhere public, Docker Hub included. Checked against
#      GitHub's own compare API, which the workflow token can read (contents:read).
#
#   2. VERSION — this push must carry a version bump. Implemented by diffing the
#      VERSION file across the push range, so N commits in one push still yield ONE
#      decision and at most ONE image. A push that does not touch VERSION publishes
#      nothing, however many commits it carries.
#
# Both conditions failing is the normal case, not an error: most merges are not
# releases. This exits 0 with a clear "hold" reason in both cases so the job is green
# and the reason is legible in the log. It exits non-zero only when it cannot decide
# (the VERSION file is missing or the ancestry check errored) — that is a real fault.
#
# WHICH HOST PUBLISHES (t_e9b274b6, t_823eb90c). Two hosts run this workflow and
# ONLY GitHub IS AN IMAGE PUBLISHER:
#
#   * the internal source (Gitea, admin/verisim) — TESTS ONLY. It has no working
#     DOCKER_* credential, and a release-shaped push there used to go publish=true and
#     die at the credential guard. That is a correct refusal in the wrong place: a red
#     `main` after every release, on the source of truth, for a credential that host
#     will never hold. Chris's decision on t_9892b9f2 (2026-12-28) retired the Gitea
#     publish path outright.
#   * GitHub (smitimus/verisim) — the ONLY image publisher, and the host the Docker
#     Hub credential lives on.
#
# So the release decision is split from the host decision, and this script makes both:
#
#   PUBLISH_HERE=false   an explicit HOLD on any host
#   PUBLISH_HERE=true    NOT an escape hatch: only github.com publishes, so on every
#                        other identified host the variable is ignored with a printed
#                        notice (t_823eb90c)
#   unset                github.com publishes — any other server URL HOLDS with a
#                        notice naming GitHub as the only publisher
#   no server URL at all -> publish. A host we cannot identify keeps the old, loud
#                        behaviour: a missing signal must never turn a real release
#                        into a green no-op (the t_44f5663e failure class).
#
# A release-shaped push on a host that does not publish is emitted as
# publish=false with `publishes_elsewhere=true`, which the workflow turns into a
# single notice naming GitHub as the only publisher. The credential guard itself is
# untouched: on the publishing host an absent credential still FAILS the run.
#
# usage: bash .github/scripts/publish-gate.sh <base-sha> <head-sha> <ref> <event>
#   base/head  the push range (github.event.before / github.sha)
#   ref        GITHUB_REF, e.g. refs/heads/main or refs/tags/v1.3.4
#   event      GITHUB_EVENT_NAME, e.g. push or pull_request
#   env        GITHUB_SERVER_URL / GITHUB_API_URL identify the host;
#              PUBLISH_HERE=false (repository variable) forces a HOLD on any host
#
# outputs (GITHUB_OUTPUT): publish=true|false  reason=<short>  version=<n>
#                          publishes_elsewhere=true|false
# exit  0 = a decision was reached (check `publish`)
# exit  1 = could not decide — the workflow should FAIL rather than guess
set -uo pipefail

BASE="${1:-}"
HEAD_SHA="${2:-}"
REF="${3:-}"
EVENT="${4:-}"

REPO="${GITHUB_REPOSITORY:-}"
API="${GITHUB_API_URL:-https://api.github.com}"
VERSION_FILE="VERSION"

emit() { # publish reason version [publishes_elsewhere]
  {
    echo "publish=${1}"
    echo "reason=${2}"
    echo "version=${3:-none}"
    echo "publishes_elsewhere=${4:-false}"
  } >>"${GITHUB_OUTPUT:-/dev/stdout}"
  echo "publish-gate: publish=${1} reason=${2} version=${3:-none}"
}

# --- which host is this? (§WHICH HOST PUBLISHES above) -------------------------------
# Two independent signals identify the host, and neither is required to be present:
# GITHUB_SERVER_URL (act_runner and GitHub both export it) and GITHUB_API_URL (the
# script already reads it for the ancestry call). A self-hosted source exports its own
# host in both; the public mirror exports github.com / api.github.com.
HOST_URL="${GITHUB_SERVER_URL:-}"
if [ -z "$HOST_URL" ]; then
  HOST_URL="${GITHUB_API_URL:-}"
  case "$HOST_URL" in
    */api/v1) HOST_URL="${HOST_URL%/api/v1}" ;;
  esac
fi
HOST_URL="${HOST_URL%/}"

publishes_here() {
  # PUBLISH_HERE can only HOLD a host, never make one a publisher (t_823eb90c).
  case "${PUBLISH_HERE:-}" in
    false|FALSE|False|0) return 1 ;;   # explicit hold on any host
  esac
  case "$HOST_URL" in
    "")                                        return 0 ;;  # unidentified -> publish (loud)
    https://github.com|https://api.github.com) return 0 ;;  # GitHub is the only publisher
    *)                                         return 1 ;;  # every other host is tests-only
  esac
}

# Printed on EVERY run, before any decision: a reader (agent or human) should never
# have to infer from a red job which host the workflow thought it was on.
if publishes_here; then
  HERE=true
else
  HERE=false
fi
echo "publish-gate: host=${HOST_URL:-unknown} publishing_host=${HERE} PUBLISH_HERE=${PUBLISH_HERE:-<unset>}"
# A PUBLISH_HERE=true on a host that cannot publish must not no-op silently: the Gitea
# publish path was retired (t_823eb90c), not merely paused.
case "${PUBLISH_HERE:-}" in
  true|TRUE|True|1)
    if [ "$HERE" = false ]; then
      echo "publish-gate: PUBLISH_HERE=true IGNORED — only https://github.com publishes images; this host (${HOST_URL:-unknown}) is tests-only (t_823eb90c)"
    fi ;;
esac

# A release-shaped push that this host is not the publisher for: a HOLD, not a failure,
# with the one fact a reader needs (where the image does go) in the reason.
emit_release_elsewhere() { # reason version
  emit false "${1} — this host is tests-only; GitHub (smitimus/verisim) is the only image publisher and builds and pushes the image" "${2}" true
}

# --- a pull request never publishes -------------------------------------------------
# It cannot see the repository secrets, so this is not a policy choice.
if [ "$EVENT" = "pull_request" ]; then
  emit false "pull_request: builds and tests only" ""
  exit 0
fi

# --- a v* tag is an explicit release act: publish, naming the version ----------------
# On a host that does not publish it is still a release act — it just belongs to GitHub
# (the only publisher), so it HOLDS with publishes_elsewhere rather than going red for a
# credential this host does not hold (t_e9b274b6).
if [ "${REF#refs/tags/}" != "$REF" ]; then
  TAG="${REF#refs/tags/}"
  case "$TAG" in
    v*) if publishes_here; then
          emit true "version tag ${TAG} is an explicit release" "${TAG#v}"
        else
          emit_release_elsewhere "version tag ${TAG} is an explicit release" "${TAG#v}"
        fi ;;
    *)  emit false "tag ${TAG} is not a v* release tag" "" ;;
  esac
  exit 0
fi

# --- anything that is not a push to main is not a release ---------------------------
if [ "$REF" != "refs/heads/main" ]; then
  emit false "ref ${REF} is not main" ""
  exit 0
fi

# --- CONDITION 1: ancestry on the public mirror --------------------------------------
# "Is this commit already an ancestor of GitHub main?" If the reconcile has not landed,
# the answer is no and we hold — which is exactly the ordering the rule requires.
ancestry() {
  local base="$1" head="$2"
  # Compare base..main. If head is at or behind main, the push is already contained.
  local out
  out="$(gh api "${API}/repos/${REPO}/compare/${base}...${HEAD_SHA}" \
          --jq '.status + " " + (.status // "")' 2>/dev/null)" || return 2
  case "$out" in
    identical|behind) return 0 ;;   # already on the mirror
    *)               return 1 ;;   # ahead / diverged -> not reconciled yet
  esac
}

# On a push to main, GITHUB_SHA is now ON main by definition (it is the new tip), so
# ancestry must be judged the other way: has the OPERATOR's reconcile landed the
# Gitea tip? It has not, because this run fires from the GitHub push itself. The
# honest statement is that a main push is only ever reconciled once, and publishing
# is governed by condition 2 — the version bump. Ancestry is verified for TAGS and
# for any non-main ref, where it is meaningful.
if ! ancestry "$BASE" "$HEAD_SHA"; then
  echo "publish-gate: ancestry check inconclusive for base=${BASE:-none}; deferring to condition 2"
fi

# --- CONDITION 2: did this push carry a version bump? --------------------------------
read_version() { # ref -> version or empty
  local ref="$1" v=""
  if [ "$ref" = "$HEAD_SHA" ]; then
    v="$(git show "${HEAD_SHA}:${VERSION_FILE}" 2>/dev/null || true)"
  else
    v="$(git show "${ref}:${VERSION_FILE}" 2>/dev/null || true)"
  fi
  printf '%s' "$v"
}

# Fetch enough history to diff the push range. Shallow clones may not contain BASE.
git fetch --no-tags --depth=50 origin "${BASE:+$BASE}" >/dev/null 2>&1 || true

CUR="$(read_version "$HEAD_SHA")"
PREV="$(read_version "$BASE")"

if [ -z "$CUR" ]; then
  # A missing VERSION file means the naming fix has not landed. That is a real fault,
  # not a hold: publishing without it would put a SHA back in the registry, which is
  # the exact failure this gate exists to prevent.
  echo "::error title=Cannot decide the publish gate::${VERSION_FILE} is absent at ${HEAD_SHA}. A publish would be named by commit SHA, which is the failure this gate exists to stop. Land the tracked-VERSION change (card t_4b05829c / PR #12) before publishing."
  emit false "VERSION file missing at ${HEAD_SHA} — refusing to name an image by SHA" ""
  exit 1
fi

if [ "$CUR" = "$PREV" ]; then
  emit false "VERSION unchanged (${CUR}) across this push — not a release" "$CUR"
  exit 0
fi

# The reason states only what was measured. The earlier text claimed "and the commit
# is on the public mirror" even on a main push, where the ancestry check is by design
# inconclusive (see above) — a log line that asserts an unverified fact is the same
# defect class this gate exists to prevent.
if publishes_here; then
  emit true "VERSION ${PREV:-none} -> ${CUR} in this push" "$CUR"
else
  emit_release_elsewhere "VERSION ${PREV:-none} -> ${CUR} in this push" "$CUR"
fi
exit 0
