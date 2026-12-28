#!/bin/bash
# =============================================================================
# The publish-tag convention, asserted by executing it (t_4b05829c).
#
# compute-push-tags.sh is the only thing that decides what a release is called
# in the registry. This harness runs it for real, against temp checkouts, for
# every branch of the contract:
#
#   * a main push publishes the TRACKED VERSION, never a bare 40-char SHA
#   * no tag is EVER a 40-character commit SHA — decision B (t_1841cfbb) dropped
#     the commit tag; the commit lives in the OCI revision label + provenance
#   * a v* tag push must agree with VERSION, or it fails
#   * a malformed / missing / disagreeing VERSION fails loudly
#   * `latest` is always present (switch.sh release pulls it)
#
# It runs against real files rather than mocks: the whole class of bug here is
# a script that exits 0 while emitting the wrong string, and a mocked
# computation would have passed forever.
#
# Usage: bash .github/scripts/publish-tag-tests.sh [checkout]
# Exit:  0 = every case passed, 1 = a case failed.
# =============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO="${1:-$(cd "${SCRIPT_DIR}/../.." && pwd)}"
COMPUTE="${SCRIPT_DIR}/compute-push-tags.sh"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

PASS=0
FAIL=0
SHA=0123456789abcdef0123456789abcdef01234567

ok()  { PASS=$((PASS + 1)); echo "  PASS  ${1}"; return 0; }
bad() { FAIL=$((FAIL + 1)); echo "  FAIL  ${1}"; [ $# -gt 1 ] && echo "        ${2}"; return 0; }

# A throwaway checkout holding just what the script reads: the script, a VERSION
# and a pyproject.toml. Deliberately not a copy of the real repo — these cases
# must not be able to pass because of something unrelated in the tree.
fixture() {
  local dir="${TMP}/$1" version="$2" pyproject_version="$3"
  mkdir -p "${dir}/.github/scripts"
  cp "${COMPUTE}" "${dir}/.github/scripts/"
  printf '%s' "${version}" > "${dir}/VERSION"
  if [ -n "${pyproject_version}" ]; then
    printf '[project]\nname = "verisim"\nversion = "%s"\n' "${pyproject_version}" \
      > "${dir}/pyproject.toml"
  fi
  echo "${dir}"
}

# run <fixture-dir> <ref> <ref_name>
#   stdout -> ${TMP}/out, stderr -> ${TMP}/err, exit code -> ${TMP}/rc
#
# The exit code goes to a FILE, not a shell variable: every caller needs
# `$(run ...)`'s stdout, and a command substitution is a subshell, so an
# `RC=$?` set in here would be discarded before the caller could read it —
# `RC: unbound variable` under `set -u`. That is not a hypothetical: it is the
# same subshell trap that made the release verifier request
# `.../manifests/` with an always-empty tag (t_ff5a70ec), and the first draft
# of this harness hit it the same way.
#
# EVERY input is pinned here, INCLUDING the ones this harness does not vary.
# The workflow-level `env:` block is inherited by the test job's pytest process and
# therefore by every child bash, so a stray `IMAGE_NAME`, `GITHUB_REF` or
# `REPO_ROOT` in the ambient environment would change the answer under test. A
# harness must not read the ambient environment; case 7 below asserts exactly that.
run() {
  local dir="$1" ref="$2" ref_name="$3"
  REPO_ROOT="${dir}" IMAGE_NAME=smiti/verisim-grocery \
    GITHUB_REF="${ref}" GITHUB_REF_NAME="${ref_name}" GITHUB_SHA="${SHA}" \
    bash "${COMPUTE}" > "${TMP}/out" 2> "${TMP}/err"
  echo $? > "${TMP}/rc"
}

out()   { cat "${TMP}/out"; }
err()   { cat "${TMP}/err"; }
rc()    { cat "${TMP}/rc"; }
field() { grep "^${1}=" "${TMP}/out" | head -1 | cut -d= -f2-; }
has_tag() {
  # No `| tr | grep -q` pipeline: on ubuntu 26.04 (uutils coreutils) `tr` dies of
  # SIGPIPE when `grep -q` exits at the first match, and under `set -o pipefail`
  # that reads as "not found" — measured as PIPESTATUS "0 141 0" (t_a96f7f37).
  # `-F` as well as `-x`: the needles are literal refs, and `grep -x` alone treats
  # the '.' in `smiti/verisim-grocery:1.3.4` as a wildcard.
  local list; list="$(field tags)"
  grep -qxF "$1" <<< "${list//,/$'\n'}"
}
# A version tag, not an opaque identifier. This is the card's actual complaint:
# Docker Hub filled up with c6280a084ecc6068…-style tags.
is_version_tag() {
  echo "$1" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$'
}

echo "compute-push-tags.sh — tag convention (t_4b05829c)"
echo

# ── 1. A main push ──────────────────────────────────────────────────────────
d="$(fixture main 1.3.4 1.3.4)"
run "${d}" refs/heads/main main

[ "$(rc)" -eq 0 ] \
  && ok "main push succeeds" \
  || bad "main push succeeds" "$(err)"

tags="$(field tags)"
version_tag="$(echo "${tags}" | tr ',' '\n' | grep -v ':latest$' | head -1 | cut -d: -f2-)"

is_version_tag "${version_tag}" \
  && ok "main push publishes a semver tag (${version_tag})" \
  || bad "main push publishes a semver tag" "the non-latest tag is '${version_tag}' out of tags=${tags}"

[ "$(field version)" = "1.3.4" ] \
  && ok "version comes from the VERSION file, not the ref" \
  || bad "version comes from the VERSION file, not the ref" "version=$(field version)"

has_tag "smiti/verisim-grocery:1.3.4" \
  && ok "the tracked version tag is in the push" \
  || bad "the tracked version tag is in the push" "tags=${tags}"

has_tag "smiti/verisim-grocery:latest" \
  && ok "latest is present (switch.sh release pulls it)" \
  || bad "latest is present" "tags=${tags}"

# Decision B (t_1841cfbb): the 40-character commit tag is gone from the publish.
# The commit lives in the image config (`org.opencontainers.image.revision`) and
# in the SLSA provenance attestation, so no tag may be a bare commit SHA.
sha_refs="$(printf '%s\n' "${tags//,/$'\n'}" | grep -E ':([0-9a-f]{40})$' || true)"
[ -z "${sha_refs}" ] \
  && ok "no 40-character commit tag is emitted" \
  || bad "no 40-character commit tag is emitted" "commit-sha ref(s): ${sha_refs} (tags=${tags})"

[ "$(echo "${tags}" | tr ',' '\n' | wc -l)" -eq 2 ] \
  && ok "main pushes exactly 2 tags (latest + version)" \
  || bad "main pushes exactly 2 tags" "tags=${tags}"

[ "$(field release)" = "false" ] \
  && ok "a main push is not a release" \
  || bad "a main push is not a release" "release=$(field release)"

# The card's headline complaint, asserted directly on the emitted list: every
# tag other than latest must be a version number. Any 40-character SHA is an
# opaque identifier and must now FAIL (it used to be tolerated).
opaque=""
IFS=',' read -r -a _tag_refs <<< "${tags}"
for _ref in "${_tag_refs[@]}"; do
  [ -z "${_ref}" ] && continue
  _tag="${_ref##*:}"
  [ "${_tag}" = "latest" ] && continue
  is_version_tag "${_tag}" && continue
  opaque="${opaque} ${_ref}"
done
[ -z "${opaque}" ] \
  && ok "no tag is an opaque identifier standing in for a version" \
  || bad "no tag is an opaque identifier standing in for a version" "offending refs:${opaque} (tags=${tags})"

# ── 2. A version tag push ───────────────────────────────────────────────────
d="$(fixture rel 1.3.4 1.3.4)"
run "${d}" refs/tags/v1.3.4 v1.3.4

[ "$(rc)" -eq 0 ] && [ "$(field release)" = "true" ] \
  && ok "a matching v* tag push is a release" \
  || bad "a matching v* tag push is a release" "rc=$(rc) $(err)"

has_tag "smiti/verisim-grocery:v1.3.4" \
  && ok "the historic v-prefixed tag shape still publishes" \
  || bad "the historic v-prefixed tag shape still publishes" "tags=$(field tags)"

[ "$(echo "$(field tags)" | tr ',' '\n' | wc -l)" -eq 3 ] \
  && ok "a release pushes 3 tags (latest + version + its v* name)" \
  || bad "a release pushes 3 tags" "tags=$(field tags)"

# ── 3. A v* tag that disagrees with VERSION must fail ────────────────────────
# Shipping it would put a version in the registry that the repo does not claim.
d="$(fixture mismatch 1.3.4 1.3.4)"
run "${d}" refs/tags/v9.9.9 v9.9.9
[ "$(rc)" -ne 0 ] && grep -q "VERSION" "${TMP}/err" \
  && ok "a v* tag disagreeing with VERSION fails, naming VERSION" \
  || bad "a v* tag disagreeing with VERSION fails" "rc=$(rc) $(err)"

# ── 4. Bad VERSION values ───────────────────────────────────────────────────
d="$(fixture notnum abcdef 1.3.4)"
run "${d}" refs/heads/main main
[ "$(rc)" -ne 0 ] \
  && ok "a non-numeric VERSION fails" \
  || bad "a non-numeric VERSION fails" "the script published $(out)"

d="$(fixture drift 1.3.4 0.1.0)"
run "${d}" refs/heads/main main
[ "$(rc)" -ne 0 ] && grep -q "pyproject" "${TMP}/err" \
  && ok "VERSION disagreeing with pyproject.toml fails, naming pyproject" \
  || bad "VERSION disagreeing with pyproject.toml fails" "rc=$(rc) $(err)"

d="$(fixture noversion '' '')"
rm -f "${d}/VERSION"
run "${d}" refs/heads/main main
[ "$(rc)" -ne 0 ] && grep -q "VERSION" "${TMP}/err" \
  && ok "a missing VERSION fails loudly (no silent fallback to the SHA)" \
  || bad "a missing VERSION fails loudly" "rc=$(rc) $(err)"

# ── 5. An unpublishable ref ─────────────────────────────────────────────────
d="$(fixture refguard 1.3.4 1.3.4)"
run "${d}" refs/heads/some-feature-branch some-feature-branch
[ "$(rc)" -ne 0 ] \
  && ok "a non-main branch ref is refused" \
  || bad "a non-main branch ref is refused" "the script published $(out)"

# ── 6. The real repo's own files agree ──────────────────────────────────────
if [ -f "${REPO}/VERSION" ]; then
  v="$(tr -d '[:space:]' < "${REPO}/VERSION")"
  is_version_tag "${v}" \
    && ok "the checked-out VERSION is a valid version (${v})" \
    || bad "the checked-out VERSION is a valid version" "VERSION reads '${v}'"
else
  bad "the checked-out VERSION exists" "no VERSION file in ${REPO}"
fi

run "${REPO}" refs/heads/main main
if [ "$(rc)" -eq 0 ]; then
  ok "the real checkout passes the script end to end ($(field tags))"
else
  bad "the real checkout passes the script end to end" "$(err)"
fi

# ── 7. The harness is immune to the ambient environment ─────────────────────
# This case exists because of a real failure, not a hypothetical one. On
# 2026-10-04 the grocery test job went red on 3 of these cases while the same
# commit was green on every developer machine: verisim-grocery.yml exports its
# inputs at the WORKFLOW level, so the pytest process inherited them and every
# child bash did too. (The variable that bit then was the second registry's
# REGISTRY_IMAGE, which no longer exists — t_563c72f1 — but the shape is the
# same: a value this harness sets to one thing, inherited as another.)
#
# A harness that passes in one environment and fails in another is not testing
# the convention, it is testing the weather. So: run this same harness with a
# hostile ambient environment and require it to give the identical answer.
#
# The child gets PUBLISH_TAG_TESTS_CHILD=1 and STOPS at this point. Without that
# guard this case re-runs the whole harness — which re-enters this case, and so
# on until the job times out. (It did, the first time: a 60s timeout, no output.)
if [ -z "${PUBLISH_TAG_TESTS_CHILD:-}" ]; then
  AMBIENT_OUT="$(mktemp)"
  PUBLISH_TAG_TESTS_CHILD=1 \
    IMAGE_NAME="someone-else/other-image" \
    GITHUB_REF="refs/tags/v9.9.9" GITHUB_REF_NAME="v9.9.9" \
    GITHUB_SHA="deadbeefdeadbeefdeadbeefdeadbeefdeadbeef" \
    REPO_ROOT="/nonexistent" \
    bash "${0}" "${REPO}" > "${AMBIENT_OUT}" 2>&1
  ambient_rc=$?
  ambient_summary="$(grep -E '^publish-tag-tests: ' "${AMBIENT_OUT}" | tail -1)"
  # Read the child's output BEFORE deleting it. This file used to be removed one
  # line above the FAIL-line grep, so grep exited 2 ("No such file or directory"),
  # `! grep` was therefore true unconditionally and the clause could never fail —
  # all it did was scatter a `grep:` line through the blocking job's log
  # (t_f9d451fc). `|| true` keeps "no match" (exit 1) from being read as an error;
  # grep -c still prints its count.
  ambient_fail_lines="$(grep -cE '^  FAIL' "${AMBIENT_OUT}" || true)"
  rm -f "${AMBIENT_OUT}"

  # Two independent readings of the same fact, because `ambient_rc` alone is not
  # the claim. The child's own summary must report `0 failed`, AND no per-case
  # verdict line may read FAIL: if a future change decouples the exit status from
  # the FAIL counter, the summary check still catches it (t_f9d451fc).
  ambient_failed="$(printf '%s\n' "${ambient_summary}" \
    | sed -nE 's/^publish-tag-tests: [0-9]+ passed, ([0-9]+) failed[[:space:]]*$/\1/p')"

  # The child's own count is one lower (it skips this case), so compare the
  # OUTCOME, the child's failed count and the per-case verdict lines — not the
  # summary string verbatim.
  if [ "${ambient_rc}" -eq 0 ] \
     && [ "${ambient_failed}" = "0" ] \
     && [ "${ambient_fail_lines}" = "0" ]; then
    ok "the result is identical under a hostile ambient environment (${ambient_summary})"
  else
    bad "the result is identical under a hostile ambient environment" \
        "with IMAGE_NAME/GITHUB_REF/REPO_ROOT exported: rc=${ambient_rc}, '${ambient_summary}', ${ambient_fail_lines} per-case FAIL line(s). This harness must pin every input, or CI fails for reasons unrelated to the convention."
  fi
fi

echo
SUMMARY="publish-tag-tests: ${PASS} passed, ${FAIL} failed"
echo "${SUMMARY}"
[ "${FAIL}" -eq 0 ]