# depfloy-queue: failure modes

Written before the E2E test and before the code. Every row names how the manager can fail, what it
must do instead, and which E2E check covers it (`check id` in `results/*.log`). Rows marked
"not covered" are known limits, not oversights.

Contract: `.context/queues-wire-protocol.md` revision 3 (sections 2 receiver side, 3, 4).
Revision 3 changed C7, B7, D4 and D6d below and added B6b, D4b, D12.

## Stated bounds (fixed before measuring)

- RSS of the manager stays **at or below 48 MB** while the platform is down and workers flood the
  socket with many distinct job names. Default caps that make this hold: 1000 distinct
  `(connection, queue, job)` keys per window, 500 snapshot rows per window, 240 buffered batches,
  8 MiB of buffered (compressed) batch bodies.
- Idle (platform up, stats child printing every 5 s, no jobs): CPU below 1 % of one core, RSS
  below 20 MB.
- SIGTERM to exit: at most 5 s, platform up or down.

## A. Stats child (`depfloy:queue-stats --interval=N`)

| # | Failure | Required behaviour | Check |
|---|---|---|---|
| A1 | Child exits non-zero right after start, again and again | Restart with capped exponential backoff (never a tight loop); `status.stats_child` = `restarting`, then `failed` after N consecutive failures; keep retrying at the cap | `child.crash_backoff`, `child.status_failed` |
| A2 | Child recovers after crashes | Back to `running`; backoff resets only after it stayed up for the healthy period | `child.recovers` |
| A3 | Child exits 0 on its own | Treated like a crash: restarted with backoff | `child.exit0_restarted` |
| A4 | Child hangs (prints nothing) and ignores SIGTERM | Watchdog kills it after the stall timeout: SIGTERM to its process group, SIGKILL after the stop deadline, pid verified gone, then restarted; counts as a failure (no backoff reset) | `child.hang_killed` |
| A5 | Child prints garbage: non-JSON, JSON that is not a snapshot, wrong `v`, framework log lines (`LOG_CHANNEL=stdout`), a 2 MB line without newline | Line skipped; child is not restarted; manager keeps running; valid lines around it are still forwarded | `child.garbage_ignored` |
| A6 | Child writes a lot to stderr | Drained and passed to the manager's own log line by line (truncated), never into a batch; child never blocks on a full stderr pipe | `child.garbage_ignored` (fake writes stderr) |
| A7 | Console binary missing / not executable | Counted as a failed start, same backoff and `failed` status; manager keeps shipping heartbeats | `child.status_failed` (start error path shares code) |
| A8 | Child receives wrong argv / cwd / env | Child is run as `console + ["depfloy:queue-stats","--interval=N","--queues=..."]` in `project_dir` with `DEPFLOY_QUEUE_SOCKET` set | `child.argv_cwd_env` |
| A9 | Pdeathsig fires because the OS thread that forked the child exited (Go runtime) | Child started and waited on a goroutine locked to its OS thread; no unexpected restarts while idle | `idle.no_restarts` (Linux run) |
| A10 | Manager killed with `kill -9` | Child dies too (Linux: Pdeathsig SIGKILL). No orphan | `kill9.child_gone` (Linux only) |
| A11 | Grandchildren spawned by the console (same process group, holding the stdout pipe) survive a restart or stop | Whole group killed on SIGHUP restart and on SIGTERM; reader not blocked by the grandchild's pipe copy | `child.group_killed_on_restart`, `child.group_killed_on_stop` |
| A11b | Grandchildren survive a `kill -9` of the manager | Pdeathsig only reaches the direct child; a grandchild that does not write to stdout can survive | **not covered** (documented limit) |
| A12 | SIGHUP during a deploy | Config re-read, old child stopped (group, deadline, SIGKILL), new child started with the new config; backoff reset | `sighup.child_swapped` |
| A13 | SIGHUP with an invalid config file | Old config kept, error logged, child still restarted (the release changed), manager does not exit | `sighup.invalid_config_kept` |

## B. Job event socket (unix datagram)

| # | Failure | Required behaviour | Check |
|---|---|---|---|
| B1 | Stale socket file left by a dead manager | Removed at start, new socket bound | `socket.stale_removed` |
| B2 | Socket path in use by a live manager | Second instance refuses to start (exit non-zero); first keeps its socket | `socket.live_refused` |
| B3 | Socket path is a regular file | Refuse to start; never delete it | `socket.regular_file_refused` |
| B4 | Socket mode | 0660 | `socket.mode_0660` |
| B5 | Datagram larger than 4096 bytes | Rejected, not aggregated, manager keeps running | `events.oversize_rejected` (Linux; macOS caps datagrams at 2048 B at the sender) |
| B6 | Malformed JSON, wrong `type`, unknown `v`, unknown outcome, negative duration, missing job | Rejected and counted in the log; not aggregated; manager keeps running | `events.malformed_rejected` |
| B6b | Rejected datagrams invisible on the platform | Counted and sent as `status.rejected_events`, carried until delivered | `events.rejected_counted` |
| B7 | Over-long `job` / `connection` / `queue` / `driver` / versions | Cut by the manager as well (sender truncation not trusted): connection 64, driver 32, job/queue 255, versions 64; the platform 422s the whole batch above these | `events.malformed_rejected` (job 255), `events.rejected_counted` (connection 64) |
| B8 | Flood (hundreds of thousands of datagrams) | Kernel queue bounds the backlog; the manager reads and aggregates in O(1) per event; RSS bounded | `flood.accounting`, `flood.rss` |
| B9 | Flood of distinct job names | Keys capped per window; events over the cap are counted in `dropped_events` | `down.accounting` (uses many keys) |
| B10 | Socket removed at exit | Removed on SIGTERM | `sigterm.socket_removed` |

## C. Aggregation (section 3)

| # | Failure | Required behaviour | Check |
|---|---|---|---|
| C1 | Counters sent as running totals | Every batch carries per-window deltas only | `agg.deltas` |
| C2 | Counts lost or double-counted | Sum over unique stored `batch_id`s equals what workers sent | `agg.sums` |
| C3 | Wrong duration bucket boundaries | Vector 9,10,49,50,249,250,999,1000,4999,5000,29999,30000,299999,300000 → `[1,2,2,2,2,2,2,1]` | `agg.buckets` |
| C4 | `wait_ms_*` / `memory_peak_bytes_max` sent although no event carried them (Rust/Go) | Group omitted per row when no event in the window carried it | `agg.optional_groups` |
| C5 | `discarded` outcome ignored | Aggregated into `discarded` | `agg.sums` |
| C6 | Snapshot rows sent more than once per queue per 10 s | At most one row per `(connection, queue)` per 10 s (by snapshot `ts`) | `snap.rate_limited` |
| C7 | `supported:false` rows lost, or forwarded every tick | Forwarded count-less (`supported:false`, `reason`) at most once per queue per 60 s (revision 3 item 12) | `snap.unsupported_forwarded_once` |
| C8 | `approximate` lost | Forwarded when present | `snap.approximate_forwarded` |
| C8b | Snapshot fields swapped or mangled; wrong `manager_version` | Rows carry exactly the console's values; null `oldest_pending_age_ms` omitted | `snap.values`, `batch.manager_version` |
| C9 | Batch body over 256 KB | Jobs split over several batches with the same window, each under the limit | `down.accounting` (many keys) + schema check of every body |

## D. Shipping (section 3 responses)

| # | Failure | Required behaviour | Check |
|---|---|---|---|
| D1 | 200 / 202 | Batch dropped, not re-sent | `resp.200`, `resp.202` |
| D2 | 503 / 429 / connection refused / timeout (slow platform) | Retried with backoff, **same `batch_id`, same body** | `resp.503_retry_same_id`, `resp.429_retry_same_id`, `resp.slow_retry_same_id` |
| D3 | 401 | Batch dropped; next batch reports `status.last_error`; following attempts wait the slow auth interval | `resp.401` |
| D4 | 413 / 422 | Batch dropped, never retried | `resp.413`, `resp.422` |
| D4b | 422 reason invisible | The platform's 422 message is copied into the next batch's `status.last_error` (≤ 200 chars) | `resp.422_message` |
| D5 | Platform down for a long time | Buffer bounded (count and bytes), oldest evicted, their events added to `dropped_events`; RSS under bound; after recovery sum(counts) + sum(dropped_events) = events sent | `down.rss`, `down.accounting`, `down.dropped_counted` |
| D6 | Heartbeat missing when nothing happens, or slipping a flush tick (75 s instead of 60 s) | Empty batch every heartbeat interval, within half a flush interval | `heartbeat.interval` (gaps 1.2-1.65 s for 1.5 s) |
| D6b | While the platform is down, heartbeats and dropped-count-only batches evict batches with real data (eviction churn) | No heartbeat queued behind undelivered batches; a window with only `dropped_events` carries the count forward instead of making a batch | `down.recovered`, `down_default.accounting` |
| D6c | RSS bound only holds with test-sized caps | Bound asserted with the default 240 batches / 8 MiB over ~280 flush intervals | `down_default.rss` |
| D6d | Batches dropped on 401/413/422 | Their job events are added to `dropped_events` of a later batch (revision 3 item 17) | resp scenarios carry no job events: **not covered by a count check**; code path shared with eviction (`down.accounting`) |
| D12 | A batch older than 24 h re-sent after the platform forgot its `batch_id` (counted twice) | Dropped before sending, its events added to `dropped_events` (`--max-batch-age`) | **not covered** by E2E (needs a 24 h outage or the flag; reviewed in code) |
| D6e | Worker sends refused by the kernel (`net.unix.max_dgram_qlen`, 10 without systemd) | Invisible to the manager; the layer drops silently by contract | measured as `env.unix_max_dgram_qlen`; documented |
| D7 | Wrong headers | `Authorization: Bearer <token>`, `Content-Type: application/json`, gzip only with `Content-Encoding: gzip` | `batch.headers` |
| D8 | Body does not match section 3 | Every received body validates against `protocol/v1-batch.schema.json` | `batch.schema` |
| D9 | Redirect to another host leaks the token | Redirects are not followed | not covered by E2E (one-line client setting) |
| D10 | Token or request body in logs | Never logged; manager log grepped for the token after every scenario | `log.no_token` |
| D11 | Insecure endpoint | `http://` only allowed for loopback hosts | `config.invalid` |

## E. Lifecycle and config

| # | Failure | Required behaviour | Check |
|---|---|---|---|
| E1 | SIGTERM with events pending | Child stopped, last batch flushed, socket removed, exit 0, all within 5 s | `sigterm.flush`, `sigterm.within_5s`, `sigterm.child_gone` |
| E2 | SIGTERM while the platform hangs | Still exits within 5 s | `sigterm.platform_hung_within_5s` |
| E3 | Invalid / missing config at start | Exit non-zero with a message, no socket created | `config.invalid` |
| E4 | `--version` | Prints the version set with `-ldflags` | `version` |
| E5 | Idle cost | CPU and RSS measured and logged | `idle.cpu`, `idle.rss` |
| E6 | Mutex held across I/O | Code rule: lock, change state, unlock, then I/O. Not directly testable; SIGTERM-under-hung-platform and flood checks would deadlock if violated | `sigterm.platform_hung_within_5s`, `flood.accounting` |
| E7 | Data race | `go test -race` on the E2E driver; the manager binary is also built with `-race` for the native run | run.sh step `race` |

## Worker pools (0.2.0)

Listed before the code; the contract is `docs/queues-pools.md` in the platform repository.

| # | Failure | Check |
|---|---|---|
| P1 | Growing restarts workers that were running | `pool.grow_keeps_pids` |
| P2 | Shrinking cuts a job short, or a stuck worker stays forever | `pool.shrink_waits`, `pool.shrink_no_loss`, `pool.deaf_killed` |
| P3 | A deploy leaves no capacity, or keeps a worker of the old release | `pool.deploy_capacity`, `pool.deploy_rolled`, `pool.deploy_release` |
| P4 | `kill -9` of the manager orphans workers | `pool.kill9_no_orphans` (Linux) |
| P5 | A command that dies at once is restarted in a tight loop; a normal exit counts as a crash | `pool.crash_backoff`, `pool.exit0_replaced`, `pool.exit12_not_crash` |
| P6 | A bad pool stops the manager or other pools | `pool.invalid_*`, `pool.crash_isolated`, `pool.broken_file_keeps_previous` |
| P7 | Scaling oscillates on a steady load, or shrinks in a short gap | `scale.steady`, `scale.*.tsv` |
| P8 | Workers are started without memory for them | `memory.blocks`, `memory.priority`, `memory.min_always_runs` |
| P9 | Scaling during a deploy; a forgotten freeze file stops it for good | `freeze.holds`, `freeze.expires` |
| P10 | Scaling stops with the platform | `scale.platform_down` |
| P11 | Decisions on old queue sizes | `stale.holds` |
| P12 | Shutdown loses the last job events or never ends | `pool.shutdown_waits`, `pool.shutdown_events`, `pool.second_signal` |
| P13 | A chatty worker blocks on its output pipe | `pool.output_drained` |
| P14 | Workers of a deleted pool stay | `pool.delete` |
| P15 | Worker output leaves the server | `pool.crash_output_local` |

## More than one server (0.4.0)

| # | Failure | Check |
|---|---|---|
| S1 | Two servers each size themselves for the whole queue | `share.total` (at most two workers more than one server) |
| S2 | Two servers oscillate on a steady load | `share.steady` (`E2E_STEADY=30m` runs it with the production intervals) |
| S3 | A server is gone and its share stays undone, also while the platform is down | `share.takes_over`, `share.stays_up` |
| S4 | A share that is not one stops other pools | `share.invalid_isolated`, `share.invalid_reported` |
| S5 | A server on an old release goes on taking jobs, or cuts the running ones | `hold.workers_stop`, `hold.jobs_finished`, `hold.takes_nothing`, `hold.with_503` |
| S6 | The hold goes with the platform, or outlives its reason | `hold.survives_platform_down`, `hold.ends_by_itself`, `hold.old_platform_lifts` |
| S7 | Workers are replaced twice for one release | `hold.not_rolled_twice` |
| S8 | The last answer, about the previous release, stops a server that was just deployed | `hold.newer_than_answer` |
| S9 | The release's name is wrong for an app in a subdirectory | `hold.subdirectory` |
| S10 | A server that was off during a deploy works on the old release until the first answer | `follow.asks_first`, `follow.platform_down` |
| S11 | The server reaches neither the platform nor is reached, but the queue is open to it | **not covered** (it goes on with what it last heard) |
