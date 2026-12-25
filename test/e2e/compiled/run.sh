#!/usr/bin/env bash
# Worker pools of the compiled runtimes: the real manager runs the real `queue:work` of a real
# Laravel Go and a real Laravel Rust app (official skeletons at the commits the layer repos pin,
# with the Depfloy layer installed), against a Redis container. The pool settings come from the
# platform's own code (ProjectQueuePool::toManagerConfig) when a checkout is given.
#
# Ways it can fail, written before the checks (id in brackets):
#
#   flags      the framework refuses a flag the manager passes, so no worker ever runs [C1]
#   work       jobs are not taken, or `concurrency` does nothing [C2]
#   grow       running workers are replaced when a pool grows [C3]
#   shrink     SIGTERM cuts a job short, or the worker never exits [C4]
#   pause      a paused pool keeps taking jobs, or does not come back [C5]
#   deploy     workers stay on the old release, or a running job is lost [C6]
#   settings   a new concurrency cuts running jobs short [C7]
#   recycle    a normal exit (--max-jobs) is taken for a crash [C7]
#   auto       no growth under load, no way back, more workers than the maximum [C8]
#   crash      a connection the app does not have looks healthy [C9]
#   stop       the manager's own exit loses a running job or leaves workers behind [C10]
#   failed     the platform cannot read the failed jobs a compiled app prints, or cannot tell
#              an app without the command [C12, parser]
#   orphans    workers outlive a manager killed with kill -9 [C11]
#
# Usage: test/e2e/compiled/run.sh [go] [rust]       (both by default; ~10 min each, cold)
#   LAYERS=dir with depfloy-queue-go and depfloy-queue-rust   (default: next to this repo)
#   PLATFORM=depfloy checkout with vendor/                    (default: settings below, by hand)
# Result: results/<runtime>-<UTC>.log. Containers and network are removed at exit.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
LAYERS=${LAYERS:-$(dirname "$ROOT")}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
TAG="dqm-compiled-$STAMP"
WORK=$(mktemp -d)
RUNTIMES=("$@"); [ ${#RUNTIMES[@]} -gt 0 ] || RUNTIMES=(go rust)

cleanup() {
  docker rm -f "$TAG-redis" "$TAG-go" "$TAG-rust" >/dev/null 2>&1
  docker network rm "$TAG" >/dev/null 2>&1
  rm -rf "$WORK"
}
trap cleanup EXIT

case "$(docker run --rm alpine:3 uname -m)" in x86_64) ARCH=amd64 ;; aarch64) ARCH=arm64 ;; *) echo "unknown docker architecture" >&2; exit 2 ;; esac
mkdir -p "$WORK/in" "$WORK/out" "$HERE/results"
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=$ARCH go build -ldflags '-X main.version=0.2.0-e2e' -o "$WORK/in/depfloy-queue" ./cmd/depfloy-queue) || exit 2
cp "$HERE"/{inside.sh,check.py} "$HERE"/testdata/{pool_job.go,pool_dispatch.go,pool_job.rs} "$WORK/in/"
# Committed state of the layers: another session may be working in their checkouts.
for r in "${RUNTIMES[@]}"; do
  mkdir -p "$WORK/in/depfloy-queue-$r"
  git -C "$LAYERS/depfloy-queue-$r" archive "${LAYER_REF:-HEAD}" | tar -x -C "$WORK/in/depfloy-queue-$r" || exit 2
  if [ -n "${PLATFORM:-}" ]; then
    # A model that is never saved: no database is opened.
    php -r '
      require $argv[1]."/vendor/autoload.php";
      $p = new App\Models\ProjectQueuePool;
      // Raw: the casts of a set() need a booted framework.
      $p->setRawAttributes(["id" => 1, "name" => "main", "queue_connection" => "redis", "queues" => "[\"high\",\"default\"]"] + App\Queues\QueuePoolRules::defaults());
      echo json_encode($p->toManagerConfig(App\Queues\QueueRuntime::from($argv[2])));
    ' "$PLATFORM" "$r" > "$WORK/in/pool-$r.json" || { head -c 600 "$WORK/in/pool-$r.json" >&2; exit 2; }
  else
    echo '{"id":"1","name":"main","connection":"redis","queues":["high","default"],"mode":"manual","processes":1,"min":1,"max":5,"target_wait_seconds":30,"priority":0,"paused":false,"sleep":3,"max_jobs":0,"max_time":3600,"stop_wait_seconds":120,"concurrency":1}' > "$WORK/in/pool-$r.json"
  fi
done

docker network create "$TAG" >/dev/null || exit 2
docker run -d --name "$TAG-redis" --network "$TAG" --network-alias redis redis:7-alpine >/dev/null || exit 2

STATUS=0
for r in "${RUNTIMES[@]}"; do
  case "$r" in go) image=golang:1.27.5-bookworm ;; rust) image=rust:1.99.1 ;; *) echo "unknown runtime $r" >&2; exit 2 ;; esac
  log="$HERE/results/$r-$STAMP.log"
  docker exec "$TAG-redis" redis-cli flushall >/dev/null
  # --init: orphans of a killed manager are reaped, as systemd does on a server.
  docker run --init --name "$TAG-$r" --network "$TAG" -v "$WORK/in:/in:ro" -v "$WORK/out:/out" "$image" bash /in/inside.sh "$r" 2>&1 | tee "$log"
  [ "${PIPESTATUS[0]}" -eq 0 ] || STATUS=1
  if [ -n "${PLATFORM:-}" ]; then
    php "$HERE/parser.php" "$PLATFORM" "$WORK/out" "$r" 2>&1 | tee -a "$log"
    [ "${PIPESTATUS[0]}" -eq 0 ] || STATUS=1
  fi
done
exit $STATUS
