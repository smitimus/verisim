#!/usr/bin/env bash
# backfill-gate.sh — decide whether the CI container's first-boot backfill is
# finished AND has actually written something, so the contract suite can start.
#
# THE RULE (t_4bb9593e): being "out of backfill" is not evidence that the
# generator has run. `control.generator_state.mode` is seeded `stopped`
# (grocery/generator/schema.sql), so a container whose uvicorn has just come up —
# but whose bootstrap/backfill thread has not started yet — answers
#
#     /grocery/status            -> mode=stopped
#     /grocery/pos/transactions  -> total=0
#
# about six seconds after `docker run`. The old gate released on
# `mode=realtime || mode=stopped` alone, so the suite started against a pre-bootstrap
# empty database (measured in job 1870 / run 696: released at 09:32:21 with
# pos.transactions=0, then the quiesced_generator fixture blocked ~211 s waiting for
# the backfill it had just paused — 283 s for a suite that normally takes 78 s).
#
# TWO CONDITIONS, both required:
#
#   1. MODE is out of backfill — `realtime`, or `stopped` for a container whose
#      generator was deliberately stopped after it ran (the case the `stopped`
#      branch was added for). `backfill` and anything unrecognised keep waiting.
#   2. ROWS > 0 — the row count of the industry's cheapest fact route (grocery:
#      pos.transactions, the same canary the contract suite's own settle fixture
#      watches). Zero rows means the generator has produced nothing yet, whatever
#      the mode says.
#
# Either condition alone is not enough: rows > 0 during `backfill` means the
# dataset is still moving, and `stopped` with zero rows is the not-yet-started
# container this gate exists for.
#
# usage: bash .github/scripts/backfill-gate.sh <mode> <rows>
#   mode   the `mode` field of GET /{industry}/status (may be empty if curl failed)
#   rows   the `total` field of the industry's canary route (may be empty/unknown)
#
# exit  0 = settled; the contract suite can run
# exit  1 = not settled yet; poll again
# exit  2 = the caller did not pass both arguments (a workflow fault, not a poll)
set -uo pipefail

if [ "$#" -ne 2 ]; then
  echo "backfill-gate: usage: $0 <mode> <rows>" >&2
  exit 2
fi

MODE="${1:-}"
ROWS="${2:-}"

wait_for() { # reason
  echo "backfill-gate: waiting — $1"
  exit 1
}

case "$MODE" in
  realtime|stopped) ;;
  "") wait_for "mode is unknown (GET /{industry}/status did not answer)" ;;
  *) wait_for "mode=${MODE} is still writing (only realtime or stopped means out of backfill)" ;;
esac

case "$ROWS" in
  ''|*[!0-9]*) wait_for "rows=${ROWS:-unknown} is not a row count, so there is no evidence the generator has run" ;;
esac

if [ "$ROWS" -le 0 ]; then
  wait_for "mode=${MODE} rows=0 — the generator has not written anything yet (a container that has not started its backfill reports mode=stopped)"
fi

echo "backfill-gate: releasing — mode=${MODE} rows=${ROWS} (out of backfill and the generator has written data)"
exit 0
