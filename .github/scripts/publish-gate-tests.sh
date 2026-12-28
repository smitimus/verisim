#!/usr/bin/env bash
# publish-gate-tests.sh — prove publish-gate.sh decides correctly, including when it
# must REFUSE.
#
# A gate that only ever passes proves nothing. These are the real cases, run against a
# throwaway git repo so they exercise the actual script rather than a description of it.
#
# Two things are asserted per case: `publish` (may this run push an image?) and
# `publishes_elsewhere` (is this a release that another host publishes?). The second
# one is what keeps a release push on the internal source GREEN with a notice instead
# of red on a credential that host does not hold (t_e9b274b6) — but it must never
# swallow a real fault, so the "missing VERSION" case is asserted on BOTH hosts.
# Only github.com publishes: the PUBLISH_HERE escape hatch was retired (t_823eb90c),
# so the internal host holds even when the variable says true.
#
# usage: bash .github/scripts/publish-gate-tests.sh
# exit  0  every case behaved as required
# exit  1  at least one did not (the gate is wrong)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
GATE="$HERE/publish-gate.sh"

# The host this harness is running on, printed up front: the last case derives its
# expectation from it, and a failing run must say which host it thought it was on.
echo "publish-gate.sh — host under test: GITHUB_SERVER_URL=${GITHUB_SERVER_URL:-<unset>} GITHUB_REPOSITORY=${GITHUB_REPOSITORY:-<unset>} PUBLISH_HERE=${PUBLISH_HERE:-<unset>}"

pass=0; fail=0
_judge() { # label expected_publish expected_exit expected_elsewhere cmd...
  local label="$1" want_pub="$2" want_rc="$3" want_ew="$4"; shift 4
  local out rc pub ew
  # Run in the throwaway repo: the gate reads VERSION with `git show`, so it must run
  # where those commits exist. (Running it from the caller's cwd was the first bug —
  # the harness deleted its own repo out from under the gate.)
  out="$(cd "$REPO" && "$@" 2>&1)"; rc=$?
  # The gate writes its verdict to $GITHUB_OUTPUT and echoes a summary line. Read the
  # FILE, not stdout: the gate also prints progress (the ancestry note), so parsing
  # stdout for 'publish=' is unreliable. (That was the second bug — all 7 cases
  # reported publish=? because the summary line was not the first match.)
  # $GITHUB_OUT must be EXPORTED: `run` sets it in its own shell, so an unexported
  # variable is invisible here and the fallback path reads a file that never exists.
  # (Third bug — the gate ran correctly and wrote its verdict; the harness looked in
  # the wrong place. A harness that cannot find the answer reports it as a wrong one.)
  pub="$(sed -n 's/^publish=\([a-z]*\)$/\1/p' "$GATE_OUT" 2>/dev/null | tail -1)"
  ew="$(sed -n 's/^publishes_elsewhere=\([a-z]*\)$/\1/p' "$GATE_OUT" 2>/dev/null | tail -1)"
  # An ABSENT field means "not elsewhere": that is how the workflow reads it too
  # (${{ steps.gate.outputs.publishes_elsewhere }} != 'true'), so a gate that stopped
  # emitting it degrades safely rather than becoming a publishing host by accident.
  ew="${ew:-false}"
  if [ "$pub" = "$want_pub" ] && [ "$rc" = "$want_rc" ] && [ "$ew" = "$want_ew" ]; then
    printf '  PASS  %-58s publish=%-5s elsewhere=%-5s exit=%s\n' "$label" "${pub:-?}" "${ew:-?}" "$rc"
    pass=$((pass+1)); return 0
  fi
  printf '  FAIL  %-58s publish=%-5s elsewhere=%-5s exit=%s  (wanted %s/%s/%s)\n' \
         "$label" "${pub:-?}" "${ew:-?}" "$rc" "$want_pub" "$want_rc" "$want_ew"
  printf '%s\n' "$out" | tail -4 | sed 's/^/          | /'
  fail=$((fail+1)); return 1
}

# A case that expects the ordinary (publishing) outcome.
result() { # label expected_publish expected_exit cmd...
  local label="$1" want_pub="$2" want_rc="$3"; shift 3
  _judge "$label" "$want_pub" "$want_rc" false "$@"
}

# A case that expects a release held for another host.
result_elsewhere() { # label expected_publish expected_exit expected_elsewhere cmd...
  local label="$1" want_pub="$2" want_rc="$3" want_ew="$4"; shift 4
  _judge "$label" "$want_pub" "$want_rc" "$want_ew" "$@"
}

TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
REPO="$TMP/repo"
GATE_OUT="$TMP/gate-out"
GATE_LOG="$TMP/gate-log"
mkdir -p "$REPO"; git -C "$REPO" init -q .
git -C "$REPO" config user.email t@t; git -C "$REPO" config user.name t

# Build a small history with two VERSION bumps, so we have real base/head pairs.
# The CHANGELOG line makes every commit REAL: `printf`ting the same version twice made
# the "docs: no version change" commit a no-op, so V2 == V1 and the "VERSION unchanged
# across a push" case was really testing a zero-length range.
mk() { # version message
  printf '%s\n' "$1" > "$REPO/VERSION"
  printf '%s\n' "$2" >> "$REPO/CHANGELOG"
  git -C "$REPO" add -A >/dev/null
  git -C "$REPO" commit -q -m "$2"
}
mk 1.3.3 "release 1.3.3"
V1="$(git -C "$REPO" rev-parse HEAD)"
mk 1.3.3 "docs: no version change"
V2="$(git -C "$REPO" rev-parse HEAD)"
mk 1.3.4 "release 1.3.4"
V3="$(git -C "$REPO" rev-parse HEAD)"

# The host is pinned EXPLICITLY on every deterministic case. Without that, this harness
# passes on a dev box (no GITHUB_SERVER_URL) and fails on the internal source's runner
# (which exports its own) — the same shipped file would then mean two different things
# depending on who ran it, which is how a gate stops being a gate.
run_on() { # server_url publish_here base head ref event
  local url="$1" ph="$2" base="$3" head="$4" ref="$5" event="$6"
  : >"$GATE_OUT"
  ( cd "$REPO" && GITHUB_OUTPUT="$GATE_OUT" GITHUB_REPOSITORY="smitimus/verisim" \
      GITHUB_SERVER_URL="$url" GITHUB_API_URL= PUBLISH_HERE="$ph" \
      bash "$GATE" "$base" "$head" "$ref" "$event" ) >"$GATE_LOG" 2>&1
  return $?     # the gate's OWN exit status must survive to `result`
}

# One extra assertion, read off the gate's printed transcript (GATE_LOG) rather than
# its verdict file: the retired escape hatch must SAY it was ignored.
note_contains() { # label needle
  local label="$1" needle="$2"
  if grep -qF "$needle" "$GATE_LOG" 2>/dev/null; then
    printf '  PASS  %-58s (log named it)\n' "$label"; pass=$((pass+1))
  else
    printf '  FAIL  %-58s (missing %q in the gate output)\n' "$label" "$needle"; fail=$((fail+1))
  fi
}

# The default cases run as the PUBLISHING host — the public mirror, which holds the
# Docker Hub credential.
run() { # base head ref event
  run_on "https://github.com" "" "$@"
}

echo "=== publish-gate.sh ==="

# 1. a pull request never publishes
r() { run "$V1" "$V3" refs/pull/1/merge pull_request; }
result "pull request holds"                 false 0 r

# 2. a v* tag publishes and names the version
r() { run "$V1" "$V3" refs/tags/v1.3.4 push; }
result "v1.3.4 tag publishes"               true  0 r

# 3. a non-v tag does NOT publish
r() { run "$V1" "$V3" refs/tags/nightly push; }
result "non-v tag holds"                    false 0 r

# 4. main push WITH a version bump publishes
r() { run "$V2" "$V3" refs/heads/main push; }
result "main push bumps 1.3.3 -> 1.3.4"    true  0 r

# 5. main push WITHOUT a version bump holds  <- the case that fixes 8-publishes-a-day
r() { run "$V1" "$V2" refs/heads/main push; }
result "main push, VERSION unchanged holds" false 0 r

# 6. a branch other than main holds
r() { run "$V1" "$V3" refs/heads/feature/x push; }
result "non-main branch holds"              false 0 r

# 7. MISSING VERSION must FAIL, not silently hold: publishing it would put a SHA tag
#    back in the registry, which is the failure this gate exists to prevent.
#    Build this on a SEPARATE branch: deleting VERSION on the fixture's master would
#    retroactively change what `git show <earlier sha>:VERSION` returns and break the
#    cases above. (Fourth harness bug — all 7 cases shared one branch, so this one
#    mutated the history the other six depended on.)
git -C "$REPO" checkout -q -b noversion "$V3"
rm -f "$REPO/VERSION"
git -C "$REPO" add -A >/dev/null; git -C "$REPO" commit -q -m "drop VERSION"
V4="$(git -C "$REPO" rev-parse HEAD)"
r() { run "$V3" "$V4" refs/heads/main push; }
result "missing VERSION FAILS (no SHA tag)" false 1 r

# ── the host rule (t_e9b274b6, t_823eb90c) ────────────────────────────────────
# A release push on a host that does not publish HOLDS with a notice naming GitHub,
# instead of going red. Each direction is asserted: the internal source holds,
# PUBLISH_HERE=true no longer publishes off GitHub (t_823eb90c retired the escape
# hatch) and the gate says the variable was ignored, GitHub's explicit opt-out holds,
# and an unidentified host keeps the old loud behaviour rather than silently skipping
# a release.

# 8. the internal source: a release-shaped main push is held FOR the mirror
r() { run_on "https://git.internal.invalid" "" "$V2" "$V3" refs/heads/main push; }
result_elsewhere "internal host: release holds for the mirror" false 0 true r

# 9. the same host, a v* release tag — also held (a tag push is release-shaped too)
r() { run_on "https://git.internal.invalid" "" "$V1" "$V3" refs/tags/v1.3.4 push; }
result_elsewhere "internal host: v* tag holds for the mirror"  false 0 true r

# 10. the RETIRED escape hatch (t_823eb90c): PUBLISH_HERE=true on a non-GitHub host
#     must NOT publish — GitHub is the only publisher — and the gate must print that
#     the variable was ignored rather than no-op silently.
r() { run_on "https://git.internal.invalid" "true" "$V2" "$V3" refs/heads/main push; }
result_elsewhere "internal host + PUBLISH_HERE=true still holds" false 0 true r
note_contains "the ignored PUBLISH_HERE=true is named in the log" "PUBLISH_HERE=true IGNORED"

# 10b. PUBLISH_HERE=true on GitHub is harmless — the variable can only HOLD a host, and
#      GitHub is the host that publishes anyway.
r() { run_on "https://github.com" "true" "$V2" "$V3" refs/heads/main push; }
result "GitHub + PUBLISH_HERE=true publishes"        true  0 r

# 11. the mirror's explicit opt-out
r() { run_on "https://github.com" "false" "$V2" "$V3" refs/heads/main push; }
result_elsewhere "mirror + PUBLISH_HERE=false holds"          false 0 true r

# 12. no host signal at all -> PUBLISH. A missing signal must never turn a real
#     release into a green no-op (the t_44f5663e failure class).
r() { run_on "" "" "$V2" "$V3" refs/heads/main push; }
result "unidentified host still publishes (never silent)"     true  0 r

# 13. and the host rule must NOT swallow the real fault: on the internal source a
#     missing VERSION still fails the run (exit 1), it does not become a green hold.
r() { run_on "https://git.internal.invalid" "" "$V3" "$V4" refs/heads/main push; }
result "internal host: missing VERSION still FAILS"           false 1 r

# 14. the host this harness is ACTUALLY running on. The expectation is derived from
#     GITHUB_REPOSITORY — an independent signal both hosts set (the checkout workspace
#     proves it: /workspace/<owner>/<repo>) — not from the same URL the gate reads. On
#     the public mirror a release must still PUBLISH; on any other host it must HOLD.
#     If GITHUB_SERVER_URL were missing on the internal host, the gate would publish
#     here and this case would fail loudly: that is the tooth. Skipped off a CI host,
#     and skipped when the operator has stated the answer explicitly.
if [ -n "${GITHUB_ACTIONS:-}" ] && [ -z "${PUBLISH_HERE:-}" ]; then
  case "${GITHUB_REPOSITORY:-}" in
    smitimus/verisim) want=true ;;
    *)                want=false ;;
  esac
  r() { : >"$GATE_OUT"; ( cd "$REPO" && GITHUB_OUTPUT="$GATE_OUT" \
           bash "$GATE" "$V2" "$V3" refs/heads/main push ) >/dev/null 2>&1; }
  if [ "$want" = true ]; then
    result "release on ${GITHUB_REPOSITORY} (the publishing host) publishes" true 0 r
  else
    result_elsewhere "release on ${GITHUB_REPOSITORY} (internal) holds"      false 0 true r
  fi
else
  echo "  SKIP  the ambient host case needs a CI host and no explicit PUBLISH_HERE"
fi

echo
if [ "$fail" -eq 0 ]; then
  echo "RESULT: $pass/$((pass+fail)) cases behaved as required"
  exit 0
fi
echo "RESULT: $fail of $((pass+fail)) cases FAILED — the gate is wrong"
exit 1
