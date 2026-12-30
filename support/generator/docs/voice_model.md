# Voice model — inbound ACD calls and outbound callbacks

`voice.calls` keeps one row per phone call (a CDR). Its `direction` column has
been constrained to `('inbound', 'outbound')` since the schema was written, and
data-lab's `mart_support_voice_service_level` publishes a `calls_inbound` /
`calls_outbound` split — but until `t_d7b54aac` the support generator in
`models/voice.py` hardcoded `'inbound'` in every INSERT row tuple, so
`calls_outbound` was structurally zero and `direction` was a single-valued
column in raw, staging and the mart.

Both directions are now emitted.

## Inbound (unchanged)

Each tick's `volumes.calls_per_day` budget sizes a number of *inbound* offered
calls (`compute_counts` → `generate_calls`). Each one picks a queue, waits
(`wait_seconds`, abandonment if too long), rings an eligible agent, and either:

| `disposition` | connected? | notes |
|---|---|---|
| `abandoned_customer` | no | gave up in the queue (or no agent was eligible) |
| `abandoned_timeout` | no | gave up ringing after a long queue wait |
| `resolved` | yes | handled on this call |
| `transferred` | yes | `transferred_to_queue_id` set; a second queue took it |
| `follow_up_ticket` | yes | `has_ticket = true`; a follow-up ticket is created |
| `voicemail` | yes | customer asked for voicemail on a connected call |

Abandoned inbound calls have `abandoned = true`, `connect_dt IS NULL` and
`agent_id IS NULL`. This is unchanged and data-lab's
`assert_support_voice_abandonment_has_no_agent` depends on it.

## Outbound callbacks (new)

A share of inbound contacts that ended **abandoned** (`abandoned_customer` /
`abandoned_timeout`), in a **`follow_up_ticket`** or as a **`voicemail`**, and
that carry a `customer_id`, are followed by one agent-dialled **outbound**
callback attempt in the same tick window:

* `queues.callback_rate` (default `0.35`) — probability of dialling back one
  such eligible inbound contact.
* `queues.callback_connect_rate` (default `0.55`) — probability the customer
  answers the callback.

Outbound row shape:

* `direction = 'outbound'`; `customer_id` is always set; `agent_id` names the
  agent who dialled; `transferred_to_queue_id` is set when a connected callback
  was transferred.
* `offered_dt` is at or after the triggering contact's `offered_dt` — a random
  60–600 s delay capped at `sim_dt`, so it equals the trigger's when the trigger
  sits exactly at `sim_dt`, and never falls outside the tick window.
  `queued_dt` carries a short dialer pacing delay (`wait_seconds`), then
  `ring_dt`, then `connect_dt` / `end_dt`.
* **Answered** (`callback_connect_rate`): `connect_dt` non-null, talk/hold/ACW
  modeled like an inbound call, `disposition` is `resolved` or `transferred`.
* **Not answered**: `connect_dt IS NULL`, `end_dt` is ring-out, `talk_seconds =
  hold_seconds = after_call_work_seconds = 0`, `disposition = 'voicemail'` — the
  disposition enum value that means "went to voicemail with no conversation".
* **`abandoned` is always `false` on an outbound call.** Queue abandonment is an
  inbound caller fact; a customer who does not pick up an outbound callback is
  not an abandonment, and an outbound attempt always carries the dialling agent
  (which would otherwise violate `assert_support_voice_abandonment_has_no_agent`).
* `has_ticket = false`; outbound callbacks do not seed tickets and therefore do
  not contribute to `follow_up_seeds` returned by `generate_calls`.
* `recording_url` follows the same 60% policy as connected inbound calls;
  `scenario_tag` is the tick's scenario tag.

`volumes.calls_per_day` still budgets **inbound** calls only; callbacks are
derived volume on top (roughly 4–6% of inbound at the defaults).
`control.generation_stats.calls_generated` (and the `generate_calls` return
value) counts every row written, inbound plus outbound.

Both new keys are in `config.py::QueueConfig` and `QueueConfig`'s entries in
`SCHEMA`, so a config volume that predates them simply keeps the dataclass
defaults.

## Downstream contract (data-lab)

No schema change was required: `support/generator/schema.sql` already declares
`CHECK (direction IN ('inbound', 'outbound'))`. What changes is the data shape:

* `raw_voice.calls.direction` and `stg_support_voice_calls.direction` now take
  both `inbound` and `outbound`.
* `mart_support_voice_service_level.calls_inbound` / `calls_outbound` are now
  both non-zero, and `calls_offered = calls_inbound + calls_outbound`.
* `mart_support_voice_service_level` mixes both directions in one (day, queue)
  row, and its columns split into two populations:
  * **Every offered call** (`count(*)`, inbound + outbound rows):
    `calls_offered`, `calls_inbound`, `calls_outbound`, `calls_abandoned` /
    `abandonment_pct` (both numerator and denominator),
    `avg_speed_of_answer_offered_seconds` / `p80_offered_seconds` (unconnected
    calls counted as `offered_dt → end_dt`), `avg_queue_wait_seconds` /
    `p80_queue_wait_seconds`, the talk/hold/ACW/handle averages, and the
    disposition counts (`calls_resolved`, `calls_follow_up_ticket`,
    `calls_transferred`, `calls_voicemail`). An **unanswered** outbound callback
    (`connect_dt IS NULL`, `disposition = 'voicemail'`) is in this population:
    it adds to `calls_offered` and `calls_voicemail`, widens the
    `abandonment_pct` denominator without adding a numerator (outbound
    `abandoned` is always false), and enters
    `avg_speed_of_answer_offered_seconds` with its ring-out time.
  * **Connected / answered calls only**: `calls_answered` (`was_connected`),
    `avg_speed_of_answer_seconds` (over `speed_of_answer_seconds IS NOT NULL`,
    i.e. connected calls only), and `resolution_pct` / `strict_resolution_pct`
    (both divided by `calls_answered`). An unanswered callback is **not** in
    `calls_answered`, `avg_speed_of_answer_seconds` or either resolution rate;
    only an answered callback (`connect_dt` non-null) is, and its
    offered→connect time includes the dialer pacing + ring.

  If data-lab wants an inbound-only queue SLA, filter `direction = 'inbound'`
  in the mart; the split columns are already there.
* `int_support_interactions.channel_detail` carries `direction` for voice, so
  outbound callbacks are distinguishable in the unioned interaction stream.
  Their `response_seconds` is `connect_dt - offered_dt` when connected and NULL
  when unanswered (so `assert_support_answer_times_match_answered` holds), and
  their `resolution_state` is `'resolved'` unless `abandoned` (which is always
  false) — outbound voicemail/unanswered rows are `resolution_state='resolved'`
  in the current intermediate model, matching how an answered inbound voicemail
  is treated. `is_first_contact_resolution` is still `interaction_status =
  'resolved'`, so a voicemail callback is not counted as resolved.
* `mart_support_agent_scorecard`: outbound callbacks always carry `agent_id`,
  so through `int_support_interactions` they are agent-attributed and enter the
  scorecard (`where i.agent_id is not null`). `interactions_handled` and
  `calls_handled` grow by the callback count; `interactions_resolved` counts
  every outbound row (`is_resolved` is `resolution_state = 'resolved'`, and
  voice `resolution_state` is `'abandoned'` only when `abandoned` — so even an
  unanswered callback counts as resolved there); `avg_response_seconds` gains
  the short dialer+ring response of answered callbacks; answered callbacks'
  `handle_seconds` (connect→end) enters `avg_handle_seconds` / `handle_minutes`,
  while unanswered callbacks have `handle_seconds` NULL. An unanswered callback
  is **handled but not answered**: `was_answered` is
  `response_seconds IS NOT NULL` (`speed_of_answer_seconds`, NULL when
  `connect_dt` is NULL), so `interactions_answered` no longer coincides with
  `interactions_handled` on rows carrying one. That breaks no test formula —
  `interactions_abandoned` stays 0 for voice and
  `assert_support_abandon_rate_definition` still passes — but it makes the
  "interactions_answered equals interactions_handled on EVERY row … every
  agent-attributed interaction in this source carries a response timestamp" note
  stale for voice in two data-lab places
  (`tests/assert_support_abandon_rate_definition.sql` and the header of
  `mart_support_agent_scorecard.sql`); Data Dev re-certifies that prose with the
  mart.

A data-lab follow-up card tracks re-ingesting and baselining the resolved
`column_profile` findings once the rebuilt image is running.
