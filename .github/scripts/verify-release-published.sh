#!/usr/bin/env bash
# =============================================================================
# verify-release-published.sh — assert a release really is on Docker Hub before
# CI is allowed to call it published.
#
# WHY THIS EXISTS
#
# A green publish job that pushed nothing is a failure this repo has already
# had once: between 2026-08-31 and 2026-09-21 `publish` reported success while
# `smiti/verisim-grocery:latest` sat frozen at 1.3.2 (t_44f5663e). The registry
# is the only witness that matters, so this reads it back instead of trusting a
# build log or a run conclusion.
#
# WHAT IT ASSERTS
#
#   the pushed ref resolves to a NON-EMPTY index digest on Docker Hub.
#
# That is the whole assertion, because Docker Hub is the only publish target
# (t_563c72f1, Chris 2026-11-29). This script used to verify a SECOND, estate-
# hosted registry as well and compare the two digests. That registry is LAN-only
# and unreachable from GitHub-hosted CI (measured in t_523adf8d), so publishing
# to it was removed rather than left to time out; there is no second digest to
# compare, and mirrors into the estate are a separate operator-run copy job.
#
# NOT A GREEN-JOB SUBSTITUTE FOR THE DIGEST
#
# It reads the registry's own response and hashes it. A draft of the dual version
# compared two EMPTY strings and printed "IDENTICAL" — the same failure as a
# green CI run that published nothing, one level down. So an empty digest is a
# hard failure here, never a match.
#
# usage:
#   verify-release-published.sh <hub-ref> [<label>]
#
#   hub-ref    e.g. smiti/verisim-grocery:416ea83c67757676fee328eb0f74b35660bbd6a2
#   label      the commit being published; defaults to $GITHUB_SHA
#
# exit 0  Docker Hub serves a non-empty index digest for the ref
# exit 1  it does not (message names the ref and what answered)
# exit 2  usage error
# =============================================================================
set -uo pipefail

HUB_REF="${1:-}"
LABEL="${2:-${GITHUB_SHA:-unknown}}"

if [ -z "$HUB_REF" ]; then
  echo "usage: $(basename "$0") <hub-ref> [label]" >&2
  exit 2
fi

# Accepts a registry HTTP error body as readily as a manifest — a 404 must be
# reported as a failure, not parsed into an empty digest.
ACCEPT='application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.oci.image.manifest.v1+json,application/vnd.docker.distribution.manifest.v2+json'

die() { echo "::error title=$1::$2"; echo "$1: $2" >&2; exit 1; }

# ---------------------------------------------------------------------------
# registry plumbing
#
# Docker Hub challenges with `Bearer realm=https://auth.docker.io/token` and that
# endpoint issues an ANONYMOUS-scope pull token for a public image, so no
# credential is sent or needed here. The Authorization header is written at
# runtime into a mode-600 file outside the repo: a secret-scrubbing pass rewrites
# any auth-header line that carries a token variable in a tracked file, and a
# literal `***` gets 401'd, which would make a perfectly pullable image look
# deleted.
# ---------------------------------------------------------------------------
hdr_file=""
body_file="$(mktemp)"
code_file="$(mktemp)"
cleanup() { rm -f "$body_file" "$code_file" ${hdr_file:+"$hdr_file"}; }
trap cleanup EXIT

split_ref() {  # ref -> echoes "host repo" where REPO EXCLUDES the tag; Hub is the default
  local ref="$1" first="${1%%/*}" path
  case "$first" in
    *.*|*:*) path="${ref#*/}" ;;
    *)       path="$ref" ;;
  esac
  # The registry host may itself carry a port, so the repo/tag split is decided by the
  # LAST colon in what is left — that is the tag separator.
  case "$path" in
    *:*) path="${path%:*}" ;;
  esac
  case "$first" in
    *.*|*:*) printf '%s %s\n' "$first" "$path" ;;
    *)       printf 'registry-1.docker.io %s\n' "$path" ;;
  esac
}

# The TAG is whatever followed that last colon, or "" when the ref names no tag.
#
# `${ref##*:}` is wrong, and it is wrong in a way that looks like a registry outage:
# on `host:5000/repo:tag` it yields `5000/repo:tag`, and on a ref with no tag at
# all it yields the host. Strip the registry first, then the tag.
ref_tag() {  # ref -> echoes the tag, or "" when the ref names no tag
  local ref="$1" path
  case "${ref%%/*}" in
    *.*|*:*) path="${ref#*/}" ;;
    *)       path="$ref" ;;
  esac
  case "$path" in
    *:*) printf '%s\n' "${path##*:}" ;;
    *)   printf '\n' ;;
  esac
}

token_for() {  # host path -> echoes an anonymous pull token (empty on failure)
  local host="$1" path="$2" url
  case "$host" in
    *docker.io*) url="https://auth.docker.io/token?service=registry.docker.io&scope=repository:${path}:pull" ;;
    *)           url="" ;;
  esac
  [ -n "$url" ] || return 0
  curl -s --max-time 20 "$url" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p'
}

index_digest() {  # ref -> echoes sha256:<hex>, or HTTP-<code>/TRANSPORT-FAILED
  #
  # The tag is computed HERE, inside this function, and never carried in a global.
  # A global set by the caller would be empty inside a command substitution, because
  # `$( )` runs in a subshell that cannot write back — which silently turned the
  # manifest URL into .../manifests/ (the repository digest endpoint) and made a
  # perfectly healthy release read as "HTTP-400 answered" (t_ff5a70ec).
  local ref="$1" host path tok tag d
  read -r host path <<<"$(split_ref "$ref")"
  tag="$(ref_tag "$ref")"
  tok="$(token_for "$host" "$path")"
  if [ -n "$tok" ]; then
    hdr_file="$(mktemp)"; chmod 600 "$hdr_file"
    printf 'header = "Authorization: Bearer %s"\n' "$tok" > "$hdr_file"
  fi
  # A transport failure and an HTTP status must stay distinguishable: DNS failure is
  # a broken probe, not evidence about the image.
  if ! curl -s --max-time 30 ${hdr_file:+--config "$hdr_file"} -H "Accept: $ACCEPT" \
        -o "$body_file" -w '%{http_code}' \
        "https://${host}/v2/${path}/manifests/${tag}" > "$code_file" 2>/dev/null; then
    rm -f ${hdr_file:+"$hdr_file"}; hdr_file=""
    echo "TRANSPORT-FAILED"
    return
  fi
  rm -f ${hdr_file:+"$hdr_file"}; hdr_file=""
  local code; code="$(tr -d ' \n' < "$code_file")"
  if [ "$code" != "200" ]; then
    echo "HTTP-${code}"
    return
  fi
  d="$(python3 -c 'import sys,hashlib;b=sys.stdin.buffer.read();print("sha256:"+hashlib.sha256(b).hexdigest())' \
        < "$body_file" 2>/dev/null)"
  [ -n "$d" ] && echo "$d"
}

digest_of() {  # ref -> index digest via imagetools, falling back to the HTTP read
  local ref="$1" d=""
  d="$(docker buildx imagetools inspect "$ref" 2>/dev/null |
       sed -n 's/^Digest:[[:space:]]*//p' | head -1)"
  if [ -n "$d" ]; then printf '%s\n' "$d"; return 0; fi
  # imagetools needs a resolvable host; fall back to speaking the registry API
  # directly, which is what the anonymous-pull check below also does.
  index_digest "$ref"
}

echo "=== verifying release ${LABEL} on Docker Hub ==="
echo "  hub : ${HUB_REF}"
echo

HUB_DIGEST="$(digest_of "$HUB_REF")"
echo "  hub index digest : ${HUB_DIGEST:-<none>}"
echo

# An empty digest is a FAILURE. Two empty strings comparing equal is precisely how
# a publish that pushed nothing gets reported as a match.
[ -z "$HUB_DIGEST" ] && die \
  "Docker Hub has no index for ${LABEL}" \
  "docker buildx imagetools inspect ${HUB_REF} returned no digest. The Hub push did not land, or the tag does not exist. Do NOT treat this run as published."

case "$HUB_DIGEST" in
  HTTP-*|TRANSPORT-FAILED)
    die "Docker Hub probe failed for ${LABEL}" \
      "${HUB_REF} answered ${HUB_DIGEST}. That is the registry's answer (or a broken probe), not a published artifact." ;;
esac

echo "=== release ${LABEL} verified on Docker Hub ==="
echo "    ${HUB_DIGEST}"
echo "    pin this digest in data-lab: $(split_ref "$HUB_REF" | cut -d' ' -f2)@${HUB_DIGEST}"
exit 0
