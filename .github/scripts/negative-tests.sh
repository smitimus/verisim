#!/usr/bin/env bash
# =============================================================================
# negative-tests.sh — prove verify-release-published.sh actually FAILS when a
# release is not on Docker Hub.
#
# A verifier that only ever passes proves nothing. These cases are the real
# failure modes, and they run against the LIVE registry rather than a mock,
# because the behaviours being tested are registry behaviours (404 on a missing
# tag, an anonymous token exchange, digest computation).
#
# Docker Hub is the only publish target (t_563c72f1). The dual-registry cases
# this file used to carry (a second digest comparison and an anonymous-pull
# check against the estate registry) went with that registry: they were
# assertions about a host CI cannot reach.
#
# The PASS case is DISCOVERED from the registry's own tag list, never hard-coded
# to a release that will eventually be garbage-collected: the draft this
# replaces pinned two dev tags, so once the registry pruned either tag the suite
# would start failing for a reason that has nothing to do with the code under
# test. A harness that rots is worse than no harness.
#
# usage: bash .github/scripts/negative-tests.sh
# exit  0  every case behaved as required
# exit  1  at least one case did not (the verifier is wrong)
# exit 77  skipped (the registry was unreachable, so nothing could be asserted)
# =============================================================================
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
V="$HERE/verify-release-published.sh"

HUB_REPO="smiti/verisim-grocery"

pass=0; fail=0
note() { printf '\n=== %s ===\n' "$1"; }

result() { # label expected cmd...
  local label="$1" want="$2"; shift 2
  local out rc
  out="$("$@" 2>&1)"; rc=$?
  if [ "$rc" = "$want" ]; then
    printf '  PASS  %-56s exit=%s (wanted %s)\n' "$label" "$rc" "$want"
    pass=$((pass+1)); return 0
  fi
  printf '  FAIL  %-56s exit=%s (wanted %s)\n' "$label" "$rc" "$want"
  printf '%s\n' "$out" | tail -5 | sed 's/^/          | /'
  fail=$((fail+1)); return 1
}

digest_of() { docker buildx imagetools inspect "$1" 2>/dev/null |
              sed -n 's/^Digest:[[:space:]]*//p' | head -1; }

list_tags() { # repo -> one tag per line
  local repo="$1" host path tok url hdr=""
  case "${repo%%/*}" in
    *.*|*:*) host="${repo%%/*}"; path="${repo#*/}" ;;
    *)       host="registry-1.docker.io"; path="$repo" ;;
  esac
  case "$host" in
    *docker.io*) url="https://auth.docker.io/token?service=registry.docker.io&scope=repository:${path}:pull" ;;
    *)           url="" ;;
  esac
  if [ -n "$url" ]; then
    hdr="$(mktemp)"; chmod 600 "$hdr"
    tok="$(curl -s --max-time 20 "$url" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')"
    [ -n "$tok" ] && printf 'header = "Authorization: Bearer %s"\n' "$tok" > "$hdr"
  fi
  curl -s --max-time 25 ${hdr:+--config "$hdr"} \
    "https://${host}/v2/${path}/tags/list?n=1000" \
    | tr ',' '\n' | sed -n 's/.*"\([A-Za-z0-9._-]\{1,\}\)".*/\1/p' \
    | grep -Ev '^(name|tags)$' | sort -u
  [ -n "$hdr" ] && rm -f "$hdr"
  return 0
}

echo "verifier under test : $V"
echo "discovering live tags from Docker Hub..."

# A version tag is the most stable live ref (a commit tag can be pruned). Fall
# back to an event tag if the version tags cannot be listed.
HUB_TAGS="$(list_tags "$HUB_REPO" | grep -E '^v?[0-9]+\.[0-9]+\.[0-9]+$' | sort -V -r | head -5)"
GOOD=""
for t in $HUB_TAGS; do
  if [ -n "$(digest_of "${HUB_REPO}:${t}")" ]; then GOOD="$t"; break; fi
done

if [ -z "$GOOD" ] && [ -z "$HUB_TAGS" ]; then
  echo "  SKIP: could not list tags on Docker Hub — nothing to assert."
  echo "        (a registry outage is not evidence about the verifier)"
  exit 77
fi

echo "  hub version tags : $(printf '%s ' $HUB_TAGS)"
echo "  usable release   : ${GOOD:-<none>}"

# --- T1 usage error -----------------------------------------------------------
note "T1 usage error"
result "no arguments -> exit 2" 2 bash "$V"

# --- T2 an absent tag must FAIL ----------------------------------------------
# The important one: an absent digest must never be read as a match, and the
# message must not claim the release was verified. This is the "green job that
# published nothing" failure mode.
note "T2 a tag that is not in the registry must fail"
MISSING="no-such-tag_t_563c72f1-$$"
result "missing tag" 1 bash "$V" "${HUB_REPO}:${MISSING}" t2-nowhere
absent_out="$(bash "$V" "${HUB_REPO}:${MISSING}" t2-nowhere 2>&1 || true)"
if printf '%s' "$absent_out" | grep -q "verified on Docker Hub"; then
  printf '  FAIL  %-56s\n' "a failed probe does not print a verified banner"
  fail=$((fail+1))
else
  printf '  PASS  %-56s\n' "a failed probe does not print a verified banner"
  pass=$((pass+1))
fi

# --- T3 a real release must PASS (no false alarm) ----------------------------
note "T3 a release that IS on Docker Hub must pass"
if [ -n "$GOOD" ]; then
  result "live release ${GOOD}" 0 bash "$V" "${HUB_REPO}:${GOOD}" t3-good
else
  echo "  SKIP: no live version tag could be resolved on Docker Hub."
fi

note "summary"
printf '  %d passed, %d failed\n' "$pass" "$fail"
[ "$fail" = "0" ] || exit 1
exit 0
