"""
The loyalty card pool is re-read per simulated day — kanban t_92b4e8b9.

THE DEFECT
----------
`pos.generate_pos_transactions` picks a transaction's `member_id` from the
`members` list its caller hands it. `run_backfill` receives ONE snapshot of that
list and writes the whole 30-day window in a single call, so before this the
pool never grew: the same 300 seeded cards took every member ticket of every
day (~290-300 distinct per day, ~95% of the seeded cohort transacting daily),
while the ~6,000 cards `signup_rate` created during the window were never
eligible for any transaction. Measured on pr-1/140, 2026-12-14:

    mart.mart_loyalty_rfm   6,676 members, 585 distinct ever active
                            2026-12-14: 585 | 2026-12-13: 288
                            recency_days = 0 for all 585 (NULL for 6,091)

so `mart_loyalty_rfm.recency_days` carried no signal at all.

THE FIX
-------
`run_backfill` re-reads the pool at the top of each simulated day — the same
refresh the realtime loop does every REFRESH_EVERY ticks — so a card signed up
on day D transacts from day D+1 onward and daily activity is spread across the
membership.

WHAT THESE TESTS PIN
--------------------
1. The refresh happens INSIDE the day loop of `run_backfill` (not only once at
   the top of the function), and before that day's hour loop.
2. The realtime loop's own refresh is untouched.
"""
import ast
import inspect

from grocery.generator import main as gen_main


def _day_loop_assignments():
    """Names assigned `pos.fetch_loyalty_members(conn)` in run_backfill's while loop."""
    src = inspect.getsource(gen_main.run_backfill)
    tree = ast.parse(src)
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.While):
            continue
        for stmt in node.body:
            if not isinstance(stmt, ast.Assign):
                continue
            if not isinstance(stmt.value, ast.Call):
                continue
            chain = []
            func = stmt.value.func
            while isinstance(func, ast.Attribute):
                chain.append(func.attr)
                func = func.value
            chain.reverse()
            if isinstance(func, ast.Name):
                chain.insert(0, func.id)
            if chain == ['pos', 'fetch_loyalty_members']:
                found.append((stmt.lineno, [t.id for t in stmt.targets
                                            if isinstance(t, ast.Name)]))
    return found


def test_run_backfill_re_reads_the_loyalty_pool_every_simulated_day():
    found = _day_loop_assignments()
    assert found, (
        'run_backfill no longer re-reads pos.fetch_loyalty_members inside its '
        'day loop — the pool freezes at the seeded 300 cards and every member '
        'who ever transacts has recency_days = 0')
    assert any('members' in targets for _line, targets in found), found


def test_the_member_refresh_runs_before_the_days_hour_loop():
    """Reading the pool AFTER writing the day would be a day late."""
    src = inspect.getsource(gen_main.run_backfill)
    tree = ast.parse(src)
    line_of_refresh = _day_loop_assignments()[0][0]
    hour_loops = [node.lineno for node in ast.walk(tree)
                  if isinstance(node, ast.For)
                  and isinstance(node.iter, ast.Call)
                  and getattr(node.iter.func, 'id', None) == 'range']
    assert hour_loops, 'run_backfill has no hour loop?'
    assert line_of_refresh < min(hour_loops), (
        'the loyalty member pool is refreshed after the hour loop — day D '
        'would transact from the previous day\'s pool')


def test_the_realtime_loop_still_refreshes_its_caches():
    src = inspect.getsource(gen_main.main)
    assert src.count('pos.fetch_loyalty_members(conn)') >= 2, (
        'the realtime loop lost its periodic member refresh')
