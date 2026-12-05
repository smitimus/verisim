#!/usr/bin/env bash
# =============================================================================
# The single-registry publish gate (t_563c72f1, replacing the t_e1b1de67 shape).
#
# What this asserts, and why it is a harness rather than a comment:
#
# Docker Hub is the ONLY publish target (Chris, 2026-12-04). A second, estate-
# hosted registry used to be an option in this workflow, driven by repository
# variables; it cannot work from GitHub-hosted CI (LAN-only, no self-hosted
# runner — measured in t_523adf8d), and with the variables unset it merely
# no-opped. "Removed" has to mean *no code path*, not "a variable that happens
# to be empty", because the next person to set that variable would otherwise
# re-arm a release that dies after the Hub push.
#
# So this checks the SHAPE of the shipped workflow and scripts:
#
#   1. tags come from the one shared script, and nothing computes them inline;
#   2. a main push emits exactly latest + version + sha, all on the Hub image,
#      and a v* tag push adds exactly its git tag name;
#   3. no shipped file mentions the second registry's variables or a second
#      registry login — with a mutation case proving that check has teeth;
#   4. the credential gate survives, is Docker-Hub-only, and does not re-grow a
#      second-registry requirement;
#   5. the artifact verification step survives and reads the ref the tag step
#      actually emits (a renamed output key would pass vacuously otherwise);
#   6. the old *dual-registry* verifier is gone, so no step can call it again.
#
# Usage: bash .github/scripts/reconciliation-tests.sh [checkout]
# Exit:  0 = every claim holds, 1 = a claim is broken.
# =============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO="${1:-$(cd "${SCRIPT_DIR}/../.." && pwd)}"
WF="${REPO}/.github/workflows/verisim-grocery.yml"
COMPUTE="${REPO}/.github/scripts/compute-push-tags.sh"
VERIFY="${REPO}/.github/scripts/verify-release-published.sh"
GATE_TESTS="${REPO}/.github/scripts/credential-gate-tests.sh"
SCRIPTS_DIR="${REPO}/.github/scripts"

PASS=0
FAIL=0
SHA=0123456789abcdef0123456789abcdef01234567
HUB_IMAGE="smiti/verisim-grocery"

ok()  { PASS=$((PASS + 1)); printf '  PASS  %s\n' "$1"; return 0; }
bad() { FAIL=$((FAIL + 1)); printf '  FAIL  %s\n' "$1"; [ $# -gt 1 ] && printf '        %s\n' "$2"; return 0; }

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# Pull the publish job's steps out of the SHIPPED workflow, so this tests the
# text that will actually run rather than a copy that can drift.
STEPS="$(python3 - "${WF}" <<'PY'
import sys, yaml
wf = yaml.safe_load(open(sys.argv[1]))
for step in wf["jobs"]["publish"]["steps"]:
    print("===STEP=== " + str(step.get("name", "<unnamed>")))
    if "run" in step:
        print(step["run"])
    if "uses" in step:
        print("USES: " + step["uses"])
    if "with" in step:
        print("WITH: " + yaml.safe_dump(step["with"], default_flow_style=True))
PY
)"

step_block() { printf '%s\n' "${STEPS}" | awk -v want="$1" '
  /^===STEP=== / { inblk = (substr($0, 12) == want) }
  inblk { print }
'; }

# NO `printf … | grep -q` here, on purpose. That idiom fails in exactly the way
# pitfall 27 describes: `grep -q` exits at the FIRST match, a still-running writer
# then dies of SIGPIPE, and `set -o pipefail` reports the PIPELINE as failed — so a
# step that IS in the list reads as missing. It bit this harness on 2026-12-04: the
# `Require Docker Hub credentials` step matched ~40% into a multi-KB STEPS buffer,
# printf was killed, and the claim failed intermittently while its sibling
# `step_block`-based claims (awk reads every byte) passed. Bash case matching has no
# writer to kill.
has_step() {
  case $'\n'"${STEPS}" in
    *$'\n'"===STEP=== $1"$'\n'*) return 0 ;;
    *) return 1 ;;
  esac
}

field() { printf '%s\n' "$1" | grep "^$2=" | head -1 | cut -d= -f2-; }

# Membership in a COMMA-separated list, tested by exact element comparison rather
# than by substring, and WITHOUT a `| tr | grep -q` pipeline.
#
# That is not a style preference. ubuntu-latest moved 24.04 -> 26.04 on
# 2026-11-15, and 26.04 ships uutils coreutils: `grep -q` exits at the FIRST
# match, the still-running `tr` then writes into a closed pipe and dies of
# SIGPIPE, and `set -o pipefail` reports the PIPELINE as failed — so a ref that
# IS in the list reads as missing, and which refs are lost depends on scheduling.
# Measured on the shipped construct: 19-22 passed / 1-4 failed per run, with
# PIPESTATUS "0 141 0" (t_a96f7f37). Splitting the list in bash removes the
# pipeline, so there is nothing left to race.
has_tag() {  # has_tag <tag-list> <full-ref>
  local list="$1"
  grep -qxF "$2" <<< "${list//,/$'\n'}"
}

echo "reconciliation gate — Docker Hub is the only publish target (t_563c72f1)"
echo

run_compute() {  # run_compute <ref> <ref_name> [extra env assignments...]
  local ref="$1" name="$2"; shift 2
  env REPO_ROOT="${REPO}" IMAGE_NAME="${HUB_IMAGE}" \
      GITHUB_REF="${ref}" GITHUB_REF_NAME="${name}" GITHUB_SHA="${SHA}" \
      "$@" bash "${COMPUTE}" 2>"${TMP}/err"
}

# ── Claim 1: the workflow computes tags through the shared script ───────────
if grep -q "compute-push-tags.sh" "${WF}"; then
  ok "the workflow computes tags through the shared script"
else
  bad "the workflow computes tags through the shared script" \
      "no compute-push-tags.sh reference — tags are being computed inline again"
fi

# Any line in the workflow that builds a tag from the ref or the sha is a second
# owner of a tag name, which is how two PRs once overwrote each other (t_e1b1de67).
inline="$(grep -nE '^\s*(tags|hub_tags|registry_tags)=' "${WF}" \
          | grep -v 'compute-push-tags' || true)"
if [ -z "${inline}" ]; then
  ok "no inline tag computation remains in the workflow"
else
  bad "no inline tag computation remains in the workflow" "${inline}"
fi

# ── Claim 2: the tag vocabulary, and it names one registry ──────────────────
MAIN_OUT="$(run_compute refs/heads/main main)"; main_rc=$?
if [ "${main_rc}" -eq 0 ]; then
  ok "a main push computes tags (exit 0)"
else
  bad "a main push computes tags" "$(cat "${TMP}/err")"
fi

MAIN_TAGS="$(field "${MAIN_OUT}" tags)"
if [ -n "$(field "${MAIN_OUT}" version)" ]; then
  ok "a main push emits a tracked version ($(field "${MAIN_OUT}" version))"
else
  bad "a main push emits a tracked version" "no version= field; main is back to SHA-only tags"
fi

for want in "${HUB_IMAGE}:latest" "${HUB_IMAGE}:${SHA}" \
            "${HUB_IMAGE}:$(field "${MAIN_OUT}" version)"; do
  if has_tag "${MAIN_TAGS}" "${want}"; then
    ok "a main push includes ${want#${HUB_IMAGE}:}"
  else
    bad "a main push includes ${want}" "not in the pushed tag list: ${MAIN_TAGS}"
  fi
done

# Exactly three refs on a main push: latest + sha + version. A fourth would be a
# vestige of the second registry's tag vocabulary (the UTC dev- tag lives there).
main_count="$(printf '%s' "${MAIN_TAGS}" | awk -F, '{print NF}')"
if [ "${main_count}" -eq 3 ]; then
  ok "a main push pushes exactly 3 tags (latest + version + sha)"
else
  bad "a main push pushes exactly 3 tags" "got ${main_count}: ${MAIN_TAGS}"
fi

# EVERY ref must name the Hub image. Anything else is a second registry, which
# cannot be reached from CI — the exact half-publish this card removes.
off_hub=""
IFS=',' read -r -a _refs <<< "${MAIN_TAGS}"
for ref in "${_refs[@]}"; do
  [ -z "${ref}" ] && continue
  case "${ref}" in
    "${HUB_IMAGE}":*) ;;
    *) off_hub="${off_hub} ${ref}" ;;
  esac
done
if [ -z "${off_hub}" ]; then
  ok "every pushed ref is the Docker Hub image (no second registry in the push)"
else
  bad "every pushed ref is the Docker Hub image" "off-Hub refs:${off_hub}"
fi

TAG_OUT="$(run_compute "refs/tags/v$(field "${MAIN_OUT}" version)" "v$(field "${MAIN_OUT}" version)")"
TAG_TAGS="$(field "${TAG_OUT}" tags)"
if has_tag "${TAG_TAGS}" "${HUB_IMAGE}:v$(field "${MAIN_OUT}" version)"; then
  ok "a v* tag push adds the git tag name (the historic v1.3.x shape)"
else
  bad "a v* tag push adds the git tag name" "tags=${TAG_TAGS}"
fi
tag_count="$(printf '%s' "${TAG_TAGS}" | awk -F, '{print NF}')"
if [ "${tag_count}" -eq 4 ]; then
  ok "a v* tag push pushes exactly 4 tags"
else
  bad "a v* tag push pushes exactly 4 tags" "got ${tag_count}: ${TAG_TAGS}"
fi

# ── Claim 3: the second registry is gone from the shipped text ──────────────
# Scanned across the workflow and every shipped (non-test) script: a leftover
# reference in a shared script is how a removed feature comes back. The *-tests.sh
# harnesses are excluded because they are fixtures — they must be free to name the
# shape they forbid — and this file is excluded for the same reason.
SECOND_REGISTRY_PAT='REGISTRY_(NAME|IMAGE|USERNAME|PASSWORD)|vars\.REGISTRY_|Log in to our registry|verify-release-in-both-registries'
scan_second_registry() {  # scan_second_registry <file> -> prints offending, non-comment lines
  # Comment lines are history, not wiring: the workflow explains WHY the second
  # registry was removed and names its variables while doing so. What must not
  # exist is a line the runner would act on.
  #
  # `-H` forces the filename onto every hit: with a single file operand grep omits
  # it, and then a finding reads as a bare line number with no file to open.
  grep -HnE "${SECOND_REGISTRY_PAT}" "$1" 2>/dev/null \
    | grep -vE ':[0-9]+:[[:space:]]*#' || true
}

offenders=""
for f in "${WF}" "${SCRIPTS_DIR}"/*.sh; do
  base="$(basename "${f}")"
  case "${base}" in
    *-tests.sh|reconciliation-tests.sh) continue ;;
  esac
  hits="$(scan_second_registry "${f}")"
  [ -n "${hits}" ] && offenders="${offenders}
${hits}"
done
if [ -z "${offenders}" ]; then
  ok "no shipped workflow or script references a second registry"
else
  bad "no shipped workflow or script references a second registry" "${offenders}"
fi

# TEETH. The scan above is a grep; prove it fails on the shape it bans. This
# fixture is the pre-removal login step, and it must be caught — otherwise the
# clean result is silence, not evidence (t_2511b438's lesson).
cat > "${TMP}/regressed-workflow.yml" <<'YAML'
jobs:
  publish:
    steps:
      - name: Log in to our registry
        uses: docker/login-action@v3
        with:
          registry: ${{ env.REGISTRY_NAME }}
          username: ${{ env.REGISTRY_USERNAME }}
          password: ${{ env.REGISTRY_PASSWORD }}
YAML
if [ -n "$(scan_second_registry "${TMP}/regressed-workflow.yml")" ]; then
  ok "the second-registry scan has teeth (the pre-removal login step is caught)"
else
  bad "the second-registry scan has teeth" "the scan passed a fixture that still logs in to a second registry"
fi

# ── Claim 4: the credential gate survives, and it is Docker-Hub-only ────────
if has_step "Require Docker Hub credentials"; then
  ok "the Docker Hub credential gate is present"
else
  bad "the Docker Hub credential gate is present" "the gate step was renamed or dropped"
fi

gate="$(step_block "Require Docker Hub credentials")"
missing_from_gate=""
for v in DOCKER_USERNAME DOCKER_PASSWORD; do
  printf '%s' "${gate}" | grep -q "${v}" || missing_from_gate="${missing_from_gate} ${v}"
done
if [ -z "${missing_from_gate}" ]; then
  ok "the gate names both Docker Hub secrets"
else
  bad "the gate names both Docker Hub secrets" "absent from the gate:${missing_from_gate}"
fi
if [ -z "$(scan_second_registry <(printf '%s' "${gate}"))" ]; then
  ok "the gate does not require a second registry's credential"
else
  bad "the gate does not require a second registry's credential" \
      "the guard still reads a REGISTRY_* variable — that is a requirement for a target that does not exist"
fi

# A gate is only honest if its behaviour is measured, so the harness that runs
# the shipped block runs here too.
if [ -f "${GATE_TESTS}" ]; then
  if bash "${GATE_TESTS}" >"${TMP}/gate.log" 2>&1; then
    ok "the gate harness passes ($(grep -oE '[0-9]+ passed, [0-9]+ failed' "${TMP}/gate.log" | tail -1))"
  else
    bad "the gate harness passes" "$(tail -3 "${TMP}/gate.log")"
  fi
else
  bad "the gate harness ships" "credential-gate-tests.sh is missing — the gate is unmeasured"
fi

# ── Claim 5: the artifact verification step survives ────────────────────────
if has_step "Verify the release is on Docker Hub"; then
  ok "the in-CI digest verification step survives"
else
  bad "the in-CI digest verification step survives" "the verification step was dropped — a green job would no longer prove anything"
fi

if [ -f "${VERIFY}" ]; then
  ok "verify-release-published.sh ships ($(wc -l < "${VERIFY}") lines)"
else
  bad "verify-release-published.sh ships" "the file is missing"
fi

verify_step="$(step_block "Verify the release is on Docker Hub")"
if printf '%s' "${verify_step}" | grep -q "steps.meta.outputs.hub_ref"; then
  ok "the verifier reads back the ref the tag step emits"
else
  bad "the verifier reads back the ref the tag step emits" \
      "no steps.meta.outputs.hub_ref consumer — the step would run with an empty ref and pass vacuously"
fi

if printf '%s\n' "${MAIN_OUT}" | grep -q "^hub_ref="; then
  ok "the script emits hub_ref"
else
  bad "the script emits hub_ref" "the verification step would pass an empty ref"
fi

# A second argument would silently re-enable the dual comparison.
if printf '%s' "${verify_step}" | grep -q "registry_ref"; then
  bad "the verifier is called with ONE ref" "the step still passes registry_ref"
else
  ok "the verifier is called with ONE ref (nothing to compare against)"
fi

# ── Claim 6: the dual-registry verifier cannot be called again ──────────────
if [ -e "${SCRIPT_DIR}/verify-release-in-both-registries.sh" ]; then
  bad "the dual-registry verifier is removed" \
      "verify-release-in-both-registries.sh still ships, so a step can reference the unreachable registry again"
else
  ok "the dual-registry verifier is removed"
fi

echo
echo "reconciliation-tests: ${PASS} passed, ${FAIL} failed"
[ "${FAIL}" -eq 0 ]
