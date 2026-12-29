# depfloy-queue

`depfloy-queue` is the per-project queue manager for Depfloy Queues. One process runs per
project on the customer's server, under supervisord, as the deploy user. It works with
Laravel PHP, Laravel Rust and Laravel Go apps and does not read the queue itself:

- It runs the app's `depfloy:queue-stats --interval=N` console command as a long-lived child
  and reads queue-size snapshots (JSON lines) from its stdout.
- It owns a unix datagram socket. The app's workers send one small JSON event to it per
  finished job attempt.
- It adds both up per window and POSTs one batch to the Depfloy platform every 15 s when
  there is something to report, and at least every 60 s as a heartbeat.
- With worker pools in its config it runs the app's `queue:work` processes and scales them
  (see "Worker pools").

The protocol is "Depfloy Queues wire protocol v1", revision 4. The batch format is checked against
[`protocol/v1-batch.schema.json`](protocol/v1-batch.schema.json).

Static binary, Go standard library only, MIT licensed.

## Build

```sh
make build            # dist/depfloy-queue-linux-amd64, dist/depfloy-queue-linux-arm64 (CGO disabled)
make test             # go vet + race detector over all Go code
make e2e              # full end-to-end run, see "Testing"
depfloy-queue --version
```

The version comes from `-ldflags "-X main.version=..."`; the Makefile uses `git describe`.

## Config file

Passed with `--config`, kept in the project's `shared/` directory. Mode `0600`, because it
holds the token.

```json
{
  "project_dir": "/home/depfloy/42/current",
  "runtime": "php",
  "console": ["php", "artisan"],
  "socket": "/home/depfloy/42/shared/depfloy-queue.sock",
  "endpoint": "https://app.depfloy.com/api/queues/ingest",
  "token": "<project queue token>",
  "stats_interval": 5,
  "watch": ["redis:default", "emails"],
  "follow_release": false
}
```

| Field | Meaning |
| -- | -- |
| `project_dir` | Absolute path; the console runs with this as its working directory. |
| `runtime` | `php`, `rust` or `go`. Copied into every batch. |
| `console` | Argv prefix of the app's console. PHP `["php","artisan"]`, Rust/Go `["./bin/app"]` (relative to `project_dir`). |
| `socket` | Absolute path of the job event socket (at most 103 bytes). Created with mode `0660`. |
| `endpoint` | Platform ingest URL. Must be `https://`; `http://` only for loopback hosts. |
| `token` | Project queue token, sent as `Authorization: Bearer`. Never logged. |
| `stats_interval` | Seconds between snapshots, 1 to 3600. Default 5. |
| `watch` | Optional extra queues, `connection:queue` or `queue`. Passed as `--queues=a,b`. |
| `follow_release` | Optional. This server gets its releases from another one: ask the platform which release is live before starting workers (see "More than one server"). |

The stats child is started as
`console + ["depfloy:queue-stats", "--interval=N", "--queues=..."]` with
`DEPFLOY_QUEUE_SOCKET` set to `socket`. Queue workers started by supervisord need the same
`DEPFLOY_QUEUE_SOCKET` in their environment to send job events.

### Flags

All have production defaults; they exist so tests can run fast and so an operator can tune
one server without a new build.

| Flag | Default | |
| -- | -- | -- |
| `--flush-interval` | 15s | batch cadence when there is data |
| `--heartbeat-interval` | 60s | longest gap between batches |
| `--retry-min` / `--retry-max` | 1s / 60s | send retry backoff (doubles per attempt) |
| `--auth-retry` | 5m | pause after the platform answers 401 |
| `--restart-min` / `--restart-max` | 1s / 60s | stats child restart backoff |
| `--healthy-after` | 30s | a child run this long resets the restart backoff |
| `--fail-after` | 5 | consecutive child failures before status `failed` |
| `--stall-timeout` | max(3 x interval, 30s) | restart a child that prints nothing for this long |
| `--stop-timeout` | 2s | SIGTERM grace for the child before SIGKILL (max 3s) |
| `--http-timeout` | 10s | one request to the platform |
| `--max-batches` / `--max-buffer-bytes` | 240 / 8 MiB | batches kept while the platform is unreachable |
| `--max-keys` | 1000 | distinct `(connection, queue, job)` per window |
| `--release-wait` | 15s | with `follow_release`, start workers after this long without an answer |
| `--max-batch-age` | 24h | a buffered batch older than this is dropped, never sent (the platform recognises a repeated `batch_id` for 24 h only) |

## Worker pools

With `pools` in the config the manager also runs the project's queue workers. Each entry is one pool:

```json
{"id": "17", "name": "emails", "connection": "redis", "queues": ["high", "emails"],
 "mode": "auto", "min": 2, "max": 10, "target_wait_seconds": 30, "priority": 0, "paused": false,
 "sleep": 3, "max_jobs": 0, "max_time": 3600, "stop_wait_seconds": 90,
 "tries": 1, "timeout": 60, "memory": 128}
```

- `mode: "manual"` keeps `processes` workers; `"auto"` keeps between `min` and `max`.
- `tries`, `timeout` and `memory` apply to PHP, `concurrency` to Rust and Go.
- SIGHUP applies a changed config. Running workers are kept unless their command changed or `project_dir`
  now resolves to another release; those get SIGTERM, finish their job and are replaced.
- A worker that ignores SIGTERM for `stop_wait_seconds` (1 to 7200) is killed. On SIGTERM the manager waits for its
  workers the same way, so give its supervisor a stop timeout above the longest `stop_wait_seconds`.
- A pool the manager cannot use is reported as `invalid`; the other pools and its previous definition keep running.

An automatic pool is sized every 5 seconds from the work it does (jobs running at once, over the last
minute) and the backlog: enough workers to clear what is pending within `target_wait_seconds`. It grows by at
most doubling every 10 seconds and shrinks by one worker every 30 seconds, after two minutes of lower demand.
Workers above `min` start only while the server has memory left for them: `memory_reserve_mb` (default: the
larger of 256 MB and 10% of RAM) is never used. Sizing pauses while `depfloy-queue.freeze` next to the socket
is younger than 30 minutes, and while queue sizes are older than a minute. It does not need the platform.

### More than one server

Several servers can run one pool, each with a manager of its own.

- `"share": 0.25` in a pool is this server's part of the queues (0 to 1, default 1). The queue's `pending` and
  `reserved` are multiplied by it; the time of the jobs this server finished is not, and neither is how long a job
  waits. So when a neighbour is gone, jobs wait longer than the target and this server grows to its own `max`,
  whatever its share says. `min` and `max` are per server.
- The platform's answer may name the live release: `{"release": "20261229100000", "hold": true}`. While
  `current` points at another release, the pools behave as paused: jobs finish and no new one is taken. It ends
  when `current` changes (to that release: no signal needed) or when a successful answer names none. Without an
  answer the last one stays.
- With `follow_release` the manager sends a batch at start and opens workers after the answer, or after
  `--release-wait` (15s) without one.

Worker output stays in the manager's log on the server (the last lines, when a worker crashes). Batches carry
counts, process ids, memory and the exit code.

## Signals

| Signal | Effect |
| -- | -- |
| `SIGHUP` | Re-read the config, restart the stats child and move worker pools to the live release (send it after a deploy). If the new file is invalid, the old config is kept, the error is logged, and the child is still restarted. |
| `SIGTERM`, `SIGINT` | Stop the child (SIGTERM to its process group, SIGKILL after `--stop-timeout`), read what is still queued on the socket, remove the socket, send one last batch, exit 0. Finishes within 5 s even if the platform hangs. With worker pools it first waits for the jobs they are on, up to the longest `stop_wait_seconds`. |

The child runs in its own process group. On Linux it also gets `SIGKILL` if the manager dies
for any reason, `kill -9` included (`PR_SET_PDEATHSIG`).

## supervisord

```ini
[program:depfloy-queue-42]
command=/home/depfloy/.depfloy/bin/depfloy-queue --config /home/depfloy/42/shared/depfloy-queue.json
user=depfloy
directory=/home/depfloy/42
autostart=true
autorestart=true
startsecs=2
stopsignal=TERM
stopwaitsecs=10
killasgroup=true
redirect_stderr=true
stdout_logfile=/home/depfloy/42/shared/logs/depfloy-queue.log
stdout_logfile_maxbytes=5MB
stdout_logfile_backups=2
```

The paths are placeholders; use wherever the binary and the project actually live.
`stopwaitsecs` is above the 5 s shutdown budget; with worker pools set it above their longest
`stop_wait_seconds`. A `console[0]` without a slash (`php`) is
looked up in the manager's `PATH`, which is supervisord's environment unless the program block
sets `environment=PATH=...`. After a deploy:
`supervisorctl signal HUP depfloy-queue-42`.

## What it sends

One JSON body per POST to `endpoint`, gzip-compressed above 1 KB
(`Content-Encoding: gzip`), never more than 256 KB uncompressed:

- `batch_id` (ULID), `sent_at`, `window` (`from`/`to`, unix seconds), `manager_version`,
  `runtime`, and `layer_version` / `framework_version` as reported by the app's console.
- `snapshots[]`: queue sizes per `(connection, queue)`: `pending`, `delayed`, `reserved`,
  `oldest_pending_age_ms` when known, `approximate` when the driver reports estimates. At most
  one row per queue per 10 s. A queue the app marks `supported:false` is sent without counts as
  `{"ts","connection","driver","queue","supported":false,"reason"}`, at most once per queue per
  60 s; the platform keeps it as status, not as a sample.
- `jobs[]`: per `(connection, queue, job)` and per window: counts of `succeeded`, `failed`,
  `released`, `discarded`; duration sum, max and 8 buckets
  (`<10, <50, <250, <1000, <5000, <30000, <300000, >=300000` ms); `wait_ms_sum/count/max` and
  `memory_peak_bytes_max` only when the events carried them. Counts are for this window only.
- `workers`: worker processes and their concurrency, summed over the pools (`0/0` without pools).
- `release`: the release the workers run (the directory `current` points at), and `held: true` while it is not the
  live one.
- `pools[]` and `scaling[]` when the config has pools: see "Worker pools".
- `status`: `stats_child` (`running` / `restarting` / `failed`), `dropped_events`,
  `rejected_events` (datagrams rejected as malformed, oversized or of an unknown `v`), and
  `last_error` (a fixed short text such as `platform answered 503`; after a 422 the platform's
  message, which names the refused field, e.g. `platform answered 422: Invalid payload: window.to.`,
  cut to 200 characters).

How responses are handled:

| Response | Action |
| -- | -- |
| 2xx (200 stored, 202 Queues not enabled) | batch done |
| 401 | batch dropped, `last_error` set, next attempt after `--auth-retry` |
| other 4xx (413, 422, ...) | batch dropped, `last_error` set (422: with the platform's message) |
| 429, 5xx, timeout, connection error | retried with backoff; the retry is the same bytes and the same `batch_id`; `Retry-After` (seconds) is honoured up to 10 minutes |

Redirects are not followed.

When the platform is unreachable, batches wait in a buffer of at most 240 batches / 8 MiB.
When it is full, the oldest batch is dropped and the job events it held are added to
`dropped_events`. The same happens to a batch refused with 401, 413 or 422 and to one older than
`--max-batch-age`: its job events (and the `rejected_events` it carried) are reported in a later
batch. Events beyond 1000 distinct job names in one window are counted there too.
The count is carried until the next batch that is built anyway: while the platform is
unreachable, the manager queues no heartbeat behind undelivered batches and builds no batch
only to report drops, so newer batches with real data are not evicted for nothing. Sum
`dropped_events` and `rejected_events` across batches; neither is per window.

## What it never sends or logs

- Job payloads, job arguments, exception messages. The app's layer does not send them to the
  socket. The manager also discards the `exception` class name in this version.
- The contents of the console's stdout or stderr. stderr lines are copied to the manager's
  own log on the server (truncated to 512 bytes, at most 60 lines a minute). stdout lines that
  are not snapshots (framework log lines, for example) are skipped and only counted.
- The token: never logged, never in an error message. Request and response bodies are not
  logged either. Rejected datagrams and skipped lines are logged as counts per reason, at most
  once a minute.

## Limits

- Datagrams larger than 4096 bytes, malformed JSON, unknown `v`, wrong `type`, unknown
  `outcome`, a missing or negative `duration_ms`, or empty `connection` / `queue` / `job` are
  rejected and counted in `rejected_events`. Names are cut again before sending, because the
  platform refuses a whole batch over its limits: `connection` 64 characters, `driver` 32,
  `queue` / `job` / `reason` 255, `layer_version` / `framework_version` 64.
- How many job events can wait on the socket before a worker's non-blocking send is refused
  is set by the kernel (`net.unix.max_dgram_qlen`), not by the manager. The kernel default is
  10 (measured in the E2E container); systemd's default sysctl config raises it to 512 (not
  measured here). With 10, a burst of more than 10 events finishing at the same instant loses
  the rest, and neither the manager nor the platform can see it.
- stdout lines longer than 256 KB are skipped without being buffered.
- The Go runtime gets a 40 MiB soft memory limit unless `GOMEMLIMIT` is set. Measured RSS
  bounds are in `test/e2e/results/`.
- `PR_SET_PDEATHSIG` reaches the direct child only. If the app's console starts processes of
  its own and the manager is killed with `kill -9`, those grandchildren can survive. On a
  normal stop or a child crash, the whole process group is killed.

## Testing

`test/e2e/FAILURE-MODES.md` lists every way this can fail and the check that covers it.
`test/e2e/run.sh` (or `make e2e`) runs the real binary against a fake app console, a fake
worker and a fake platform:

1. `go vet` and `go test -race ./...`.
2. Native run: manager built with `-race`, E2E driver run with `go test -race`.
3. Linux run: the static linux binary in a throwaway `ubuntu:24.04` container
   (`--network none`, uid 1000, `--init`), the whole suite again plus the `kill -9` orphan
   check. RSS and CPU bounds are asserted here.
4. Both linux binaries are checked to be static ELF files.

`test/e2e/compiled/run.sh` runs the pools with the real `queue:work` of a Laravel Go and a Laravel
Rust app (needs the layer repositories next to this one, and pulls images).

Each run writes `test/e2e/results/<UTC time>.log` (one `PASS`/`FAIL`/`SKIP`/`METRIC` line per
check) and exits non-zero on any failure. It needs Go 1.26 and Docker with the
`ubuntu:24.04` image present locally; it does not pull images.

## License

MIT, see [LICENSE](LICENSE).
