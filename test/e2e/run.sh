#!/usr/bin/env bash
# End-to-end test of the real depfloy-queue binary.
#
#   1. go vet + go test -race ./... on both modules (the E2E driver is the only Go test code)
#   2. native run: race-instrumented manager, fake console, fake worker, fake platform
#   3. Linux run: static linux binary (CGO disabled) in a throwaway ubuntu:24.04 container,
#      the whole suite again, including the kill -9 orphan check
#   4. cross-build check: linux/amd64 and linux/arm64 binaries are static ELF files
#
# Writes test/e2e/results/<UTC timestamp>.log and exits non-zero on any failed check.
# Options: --native-only, --linux-only. Env: E2E_IMAGE (default ubuntu:24.04).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
E2E="$ROOT/test/e2e"
RESULTS="$E2E/results"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
LOG="$RESULTS/$TS.log"
IMAGE="${E2E_IMAGE:-ubuntu:24.04}"
VERSION="0.0.0-e2e.$TS"
CONTAINER="depfloy-queue-e2e-$TS-$$"
GO="${GO:-go}"
RUN_NATIVE=1
RUN_LINUX=1
case "${1:-}" in
  --native-only) RUN_LINUX=0 ;;
  --linux-only) RUN_NATIVE=0 ;;
  "") ;;
  *) echo "usage: $0 [--native-only|--linux-only]" >&2; exit 2 ;;
esac

mkdir -p "$RESULTS"
BUILD="$(mktemp -d /tmp/dq-e2e-build.XXXXXX)"
cleanup() {
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$BUILD"
}
trap cleanup EXIT

note() { echo "$*" | tee -a "$LOG"; }
failures=0
step() { # step <name> <command...>
  local name="$1"; shift
  if "$@" >>"$LOG.tmp" 2>&1; then
    note "PASS step.$name"
  else
    note "FAIL step.$name (output below)"
    cat "$LOG.tmp" | tail -n 60 | sed 's/^/    /' | tee -a "$LOG"
    failures=$((failures + 1))
  fi
  rm -f "$LOG.tmp"
}

note "# depfloy-queue E2E $TS"
note "# host: $(uname -sm), $($GO version)"
LDFLAGS="-s -w -X main.version=$VERSION"

# ---------------------------------------------------------------- static checks
step vet_manager bash -c "cd '$ROOT' && $GO vet ./..."
step vet_e2e bash -c "cd '$E2E' && $GO vet ./..."
step race_unit_manager bash -c "cd '$ROOT' && $GO test -race ./..."

# ---------------------------------------------------------------- cross builds
for arch in amd64 arm64; do
  step "build_linux_$arch" bash -c "cd '$ROOT' && CGO_ENABLED=0 GOOS=linux GOARCH=$arch $GO build -trimpath -ldflags '$LDFLAGS' -o '$BUILD/linux-$arch/depfloy-queue' ./cmd/depfloy-queue"
  if command -v file >/dev/null; then
    desc="$(file -b "$BUILD/linux-$arch/depfloy-queue" 2>/dev/null || true)"
    if [[ "$desc" == *"statically linked"* && "$desc" == *ELF* ]]; then
      note "PASS build.static_linux_$arch $desc"
    else
      note "FAIL build.static_linux_$arch $desc"; failures=$((failures + 1))
    fi
  fi
done

# ---------------------------------------------------------------- native run
if [[ $RUN_NATIVE == 1 ]]; then
  step build_native_race bash -c "cd '$ROOT' && $GO build -race -ldflags '-X main.version=$VERSION' -o '$BUILD/native/depfloy-queue' ./cmd/depfloy-queue"
  step build_native_fakes bash -c "cd '$E2E' && $GO build -o '$BUILD/native/fakeconsole' ./fakeconsole && $GO build -o '$BUILD/native/fakeworker' ./fakeworker"
  note "# native run ($(uname -s)/$(uname -m)), manager built with -race, driver run with go test -race"
  set +e
  (cd "$E2E" && \
    E2E_MANAGER="$BUILD/native/depfloy-queue" E2E_FAKECONSOLE="$BUILD/native/fakeconsole" \
    E2E_FAKEWORKER="$BUILD/native/fakeworker" E2E_SCHEMA="$ROOT/protocol/v1-batch.schema.json" \
    E2E_RESULT_LOG="$LOG" E2E_EXPECT_VERSION="$VERSION" GORACE=atexit_sleep_ms=0 E2E_RACE_MANAGER=1 E2E_LABEL="native-$(uname -s)" \
    $GO test -race -count=1 -timeout 10m -v . >"$RESULTS/$TS.native.out" 2>&1)
  rc=$?
  set -e
  if [[ $rc != 0 ]]; then note "FAIL step.native_go_test exit=$rc (see $TS.native.out)"; failures=$((failures + 1)); else note "PASS step.native_go_test"; fi
fi

# ---------------------------------------------------------------- linux run
if [[ $RUN_LINUX == 1 ]]; then
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    note "FAIL step.linux image $IMAGE not present locally (not pulling)"; failures=$((failures + 1))
  else
    case "$(docker image inspect "$IMAGE" --format '{{.Architecture}}')" in
      arm64|aarch64) LARCH=arm64 ;;
      amd64|x86_64) LARCH=amd64 ;;
      *) LARCH="" ;;
    esac
    if [[ -z "$LARCH" ]]; then
      note "FAIL step.linux unknown image architecture"; failures=$((failures + 1))
    else
      L="$BUILD/linux-$LARCH"
      step build_linux_fakes bash -c "cd '$E2E' && CGO_ENABLED=0 GOOS=linux GOARCH=$LARCH $GO build -o '$L/fakeconsole' ./fakeconsole && CGO_ENABLED=0 GOOS=linux GOARCH=$LARCH $GO build -o '$L/fakeworker' ./fakeworker && CGO_ENABLED=0 GOOS=linux GOARCH=$LARCH $GO test -c -o '$L/e2e.test' ."
      cp "$ROOT/protocol/v1-batch.schema.json" "$L/schema.json"
      note "# linux run in a throwaway $IMAGE container ($LARCH), static manager, CGO disabled, uid 1000"
      touch "$RESULTS/$TS.linux.log"
      set +e
      docker run --rm --init --name "$CONTAINER" --user 1000:1000 --network none \
        -v "$L:/e2e:ro" -v "$RESULTS:/results" -w /tmp \
        -e E2E_MANAGER=/e2e/depfloy-queue -e E2E_FAKECONSOLE=/e2e/fakeconsole -e E2E_FAKEWORKER=/e2e/fakeworker \
        -e E2E_SCHEMA=/e2e/schema.json -e E2E_RESULT_LOG="/results/$TS.linux.log" \
        -e E2E_EXPECT_VERSION="$VERSION" -e E2E_LABEL="linux-$LARCH" \
        "$IMAGE" /e2e/e2e.test -test.count=1 -test.timeout 10m -test.v >"$RESULTS/$TS.linux.out" 2>&1
      rc=$?
      set -e
      cat "$RESULTS/$TS.linux.log" >>"$LOG"
      rm -f "$RESULTS/$TS.linux.log"
      if [[ $rc != 0 ]]; then note "FAIL step.linux_go_test exit=$rc (see $TS.linux.out)"; failures=$((failures + 1)); else note "PASS step.linux_go_test"; fi
    fi
  fi
fi

pass=$(grep -c '^PASS' "$LOG" || true)
fail=$(grep -c '^FAIL' "$LOG" || true)
skip=$(grep -c '^SKIP' "$LOG" || true)
note "# total pass=$pass fail=$fail skip=$skip"
note "# result log: $LOG"
if [[ $fail -gt 0 || $failures -gt 0 ]]; then
  grep '^FAIL' "$LOG" >&2 || true
  exit 1
fi
