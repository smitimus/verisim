#!/usr/bin/env python3
"""
Refresh a verisim database through the API — the caller of `POST /{industry}/generator/reset`.

Exists so the destructive re-seed is a version-controlled, reviewable operation instead of
a shell history line. Before this, getting N days of fresh mock data meant moving a postgres
data dir out of the way by hand (AGENTS.md, "Postgres data dir upgrades") — which is
ungated, unlogged, and cannot be called from a pipeline.

Usage:

    # wipe and rebuild 30 days, then wait for the backfill to finish
    python scripts/refresh_database.py --base-url http://localhost:8010

    # wipe and rebuild 7 days, do not wait
    python scripts/refresh_database.py --base-url http://localhost:8010 --days 7 --no-wait

    # dry run: report what would be cleared, change nothing
    python scripts/refresh_database.py --base-url http://localhost:8010 --dry-run

Exit codes: 0 success, 1 failure, 2 refused (a backfill was in flight, or the guard
rejected the call), 130 interrupted.

Why it waits for the backfill rather than returning on the POST: `POST /generator/reset`
re-arms the generator and returns immediately — the reseed is done by the generator process
on its own schedule, exactly as the first-boot backfill does. A caller that needs the data
*present* (data-lab's e2e full-cycle is the reason this endpoint was wanted) has to wait for
`/{industry}/stats/backfill-progress` to report completion, so that wait lives here rather
than being reimplemented, differently, in every caller.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

CONFIRM_TOKEN = "WIPE_AND_RESEED"
DEFAULT_TIMEOUT = 30.0


class ApiError(RuntimeError):
    def __init__(self, status, body):
        self.status = status
        self.body = body
        super().__init__(f"HTTP {status}: {body}")


def request(base_url, path, method="GET", params=None, timeout=DEFAULT_TIMEOUT):
    """One API call. Raises ApiError on a non-2xx so the caller can distinguish refusal."""
    url = f"{base_url.rstrip('/')}{path}"
    if params:
        pairs = [f"{k}={urllib.parse.quote(str(v))}" for k, v in params.items()]
        url = f"{url}?{'&'.join(pairs)}"
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as exc:
        raise ApiError(exc.code, exc.read().decode()[:400]) from None
    except urllib.error.URLError as exc:
        raise SystemExit(f"cannot reach {url}: {exc.reason}")


def wait_for_backfill(base_url, industry, poll_seconds, deadline_seconds, quiet):
    """
    Block until the generator leaves backfill mode.

    Polls `/stats/backfill-progress`, which reports `in_progress: false` once the generator
    has switched to realtime — the same signal the CI integration job waits on before it
    runs the API contract tests, so "done" means the same thing here as it does there.
    """
    deadline = time.monotonic() + deadline_seconds
    last_reported = None
    while time.monotonic() < deadline:
        try:
            progress = request(base_url, f"/{industry}/stats/backfill-progress")
        except ApiError as exc:
            raise SystemExit(f"cannot read backfill progress: {exc}")
        if not progress.get("in_progress"):
            return True
        pct = progress.get("pct_complete")
        if pct != last_reported and not quiet:
            print(f"  backfill {pct}% "
                  f"({progress.get('days_remaining', '?')} days remaining)", flush=True)
            last_reported = pct
        time.sleep(poll_seconds)
    return False


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Wipe and rebuild a verisim database through the API.")
    parser.add_argument("--base-url", default="http://localhost:8010",
                        help="API root (default: http://localhost:8010)")
    parser.add_argument("--industry", default="grocery",
                        help="industry to refresh (default: grocery)")
    parser.add_argument("--days", type=int, default=30,
                        help="days of history to regenerate (default: 30)")
    parser.add_argument("--no-wait", action="store_true",
                        help="return as soon as the generator is re-armed")
    parser.add_argument("--poll-seconds", type=float, default=15.0)
    parser.add_argument("--timeout-minutes", type=float, default=60.0,
                        help="give up waiting for the backfill after this long")
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--dry-run", action="store_true",
                        help="report what would be cleared; change nothing")
    args = parser.parse_args(argv)

    if not 1 <= args.days <= 3650:
        print(f"--days must be 1..3650, got {args.days}", file=sys.stderr)
        return 1

    def say(*parts):
        if not args.quiet:
            print(*parts, flush=True)

    say(f"verisim refresh: {args.industry} @ {args.base_url}")

    # Preflight. A reset is refused while a backfill is in flight, so finding that out here
    # — before the POST — turns a 409 into a clear message and a non-destructive exit.
    try:
        status = request(args.base_url, f"/{args.industry}/status")
    except ApiError as exc:
        print(f"preflight failed: {exc}", file=sys.stderr)
        return 1

    state = status.get("state", {})
    say(f"  current mode={state.get('mode')} "
        f"running={state.get('is_running')} paused={state.get('is_paused')}")
    if state.get("mode") == "backfill":
        progress = request(args.base_url, f"/{args.industry}/stats/backfill-progress")
        print(
            f"refusing: a backfill is in flight "
            f"({progress.get('start')} → {progress.get('end')}, at "
            f"{progress.get('current')}). Wait for it, or stop it with\n"
            f"  curl -XPOST {args.base_url}/{args.industry}/generator/stop\n"
            f"then re-run. Nothing was changed.",
            file=sys.stderr,
        )
        return 2

    if args.dry_run:
        say("  --dry-run: not calling the reset endpoint. Nothing was changed.")
        say(f"  would wipe generated data and rebuild {args.days} days "
            f"(confirm token {CONFIRM_TOKEN})")
        return 0

    say(f"  resetting and rebuilding {args.days} days...")
    try:
        report = request(
            args.base_url,
            f"/{args.industry}/generator/reset",
            method="POST",
            params={"confirm": CONFIRM_TOKEN, "backfill_days": args.days},
            # The wipe itself is one transaction over every generated table, so it is not
            # instant on a large database. Do not let the client give up mid-wipe.
            timeout=max(DEFAULT_TIMEOUT, 600.0),
        )
    except ApiError as exc:
        print(f"reset refused or failed: {exc}", file=sys.stderr)
        return 2 if exc.status in (400, 409) else 1

    say(f"  cleared {report['rows_cleared']:,} rows from "
        f"{len(report['tables_cleared'])} tables")
    if report.get("tables_skipped_absent"):
        say(f"  skipped (absent in this data dir): "
            f"{', '.join(report['tables_skipped_absent'])}")
    say(f"  regenerating {report['backfill_start']} → {report['backfill_end']}")

    if args.no_wait:
        say("  --no-wait: the generator is re-armed; the reseed continues in the background.")
        return 0

    say("  waiting for the backfill to finish...")
    finished = wait_for_backfill(
        args.base_url, args.industry, args.poll_seconds,
        args.timeout_minutes * 60, args.quiet)
    if not finished:
        print(f"timed out after {args.timeout_minutes:.0f} min waiting for the backfill; "
              f"the generator is still running it", file=sys.stderr)
        return 1
    say("done — the database is rebuilt and the generator is back in realtime.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        sys.exit(130)