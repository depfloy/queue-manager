package e2e

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Environment set by run.sh.
var (
	binManager    = os.Getenv("E2E_MANAGER")
	binConsole    = os.Getenv("E2E_FAKECONSOLE")
	binWorker     = os.Getenv("E2E_FAKEWORKER")
	schemaPath    = os.Getenv("E2E_SCHEMA")
	resultLogPath = os.Getenv("E2E_RESULT_LOG")
	expectVersion = os.Getenv("E2E_EXPECT_VERSION")
	raceBuild     = os.Getenv("E2E_RACE_MANAGER") == "1"
	label         = os.Getenv("E2E_LABEL")

	batchSchema *jsonschema.Schema
	rec         *recorder
)

const maxBodyBytes = 256 * 1024

// Fast intervals so the suite runs in about a minute. Later flags win.
var fastFlags = []string{
	"--flush-interval=300ms", "--heartbeat-interval=1500ms",
	"--retry-min=200ms", "--retry-max=1s", "--auth-retry=2s",
	"--restart-min=200ms", "--restart-max=1600ms", "--healthy-after=3s", "--fail-after=3",
	"--stall-timeout=10s", "--stop-timeout=1s", "--http-timeout=1s",
}

func TestMain(m *testing.M) {
	for name, v := range map[string]string{"E2E_MANAGER": binManager, "E2E_FAKECONSOLE": binConsole,
		"E2E_FAKEWORKER": binWorker, "E2E_SCHEMA": schemaPath, "E2E_RESULT_LOG": resultLogPath} {
		if v == "" {
			fmt.Fprintf(os.Stderr, "%s not set; run test/e2e/run.sh\n", name)
			os.Exit(2)
		}
	}
	c := jsonschema.NewCompiler()
	sch, err := c.Compile(schemaPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "schema:", err)
		os.Exit(2)
	}
	batchSchema = sch
	rec, err = newRecorder(resultLogPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if b, err := os.ReadFile("/proc/sys/net/unix/max_dgram_qlen"); err == nil {
		rec.metric("env.unix_max_dgram_qlen", strings.TrimSpace(string(b)))
	}
	code := m.Run()
	failed := rec.close()
	if failed > 0 && code == 0 {
		code = 1
	}
	os.Exit(code)
}

// ---------------------------------------------------------------- recorder

type recorder struct {
	mu                sync.Mutex
	f                 *os.File
	pass, fail, skips int
}

func newRecorder(path string) (*recorder, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	r := &recorder{f: f}
	r.line(fmt.Sprintf("# run %s label=%s goos=%s goarch=%s race_manager=%v", time.Now().UTC().Format(time.RFC3339), label, runtime.GOOS, runtime.GOARCH, raceBuild))
	return r, nil
}

func (r *recorder) line(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprintln(r.f, s)
}

func (r *recorder) check(t *testing.T, id string, ok bool, format string, args ...any) {
	t.Helper()
	detail := fmt.Sprintf(format, args...)
	r.mu.Lock()
	if ok {
		r.pass++
	} else {
		r.fail++
	}
	r.mu.Unlock()
	status := "PASS"
	if !ok {
		status = "FAIL"
		t.Errorf("%s: %s", id, detail)
	} else {
		t.Logf("%s: %s", id, detail)
	}
	r.line(fmt.Sprintf("%s %s %s", status, id, detail))
}

func (r *recorder) skip(t *testing.T, id, reason string) {
	t.Helper()
	r.mu.Lock()
	r.skips++
	r.mu.Unlock()
	t.Logf("SKIP %s: %s", id, reason)
	r.line(fmt.Sprintf("SKIP %s %s", id, reason))
}

func (r *recorder) metric(name, value string) {
	r.line(fmt.Sprintf("METRIC %s %s", name, value))
}

func (r *recorder) close() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprintf(r.f, "# summary label=%s pass=%d fail=%d skip=%d\n", label, r.pass, r.fail, r.skips)
	r.f.Close()
	return r.fail
}

// ---------------------------------------------------------------- platform

type request struct {
	At            time.Time
	Code          int
	Header        http.Header
	Raw           []byte // decompressed body
	CompressedLen int
	Gzipped       bool
	BatchID       string
	Map           map[string]any
	Batch         batch
	DecodeErr     error
}

type batch struct {
	V                int     `json:"v"`
	BatchID          string  `json:"batch_id"`
	SentAt           int64   `json:"sent_at"`
	ManagerVersion   string  `json:"manager_version"`
	Runtime          string  `json:"runtime"`
	LayerVersion     *string `json:"layer_version"`
	FrameworkVersion *string `json:"framework_version"`
	Window           struct {
		From int64 `json:"from"`
		To   int64 `json:"to"`
	} `json:"window"`
	Snapshots []map[string]any `json:"snapshots"`
	Jobs      []jobRow         `json:"jobs"`
	Workers   struct {
		Processes   int `json:"processes"`
		Concurrency int `json:"concurrency"`
	} `json:"workers"`
	Status struct {
		StatsChild     string  `json:"stats_child"`
		DroppedEvents  int64   `json:"dropped_events"`
		RejectedEvents int64   `json:"rejected_events"`
		LastError      *string `json:"last_error"`
	} `json:"status"`
}

type jobRow struct {
	Connection string   `json:"connection"`
	Queue      string   `json:"queue"`
	Job        string   `json:"job"`
	Succeeded  int64    `json:"succeeded"`
	Failed     int64    `json:"failed"`
	Released   int64    `json:"released"`
	Discarded  int64    `json:"discarded"`
	DurSum     int64    `json:"duration_ms_sum"`
	DurMax     int64    `json:"duration_ms_max"`
	Buckets    [8]int64 `json:"duration_ms_buckets"`
	WaitSum    *int64   `json:"wait_ms_sum"`
	WaitCount  *int64   `json:"wait_ms_count"`
	WaitMax    *int64   `json:"wait_ms_max"`
	MemMax     *int64   `json:"memory_peak_bytes_max"`
	rawKeys    map[string]bool
}

func (j jobRow) total() int64 { return j.Succeeded + j.Failed + j.Released + j.Discarded }

type responder func(n int, batchID string) (code int, delay time.Duration)

type platform struct {
	mu      sync.Mutex
	addr    string
	srv     *http.Server
	reqs    []request
	respond responder
	release string // named in every answer when set
	hold    bool
}

// live makes every later answer name the live release.
func (p *platform) live(release string, hold bool) {
	p.mu.Lock()
	p.release, p.hold = release, hold
	p.mu.Unlock()
}

func always(code int) responder {
	return func(int, string) (int, time.Duration) { return code, 0 }
}

func newPlatform(t *testing.T, resp responder) *platform {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &platform{addr: ln.Addr().String(), respond: resp}
	p.serve(ln)
	t.Cleanup(p.Down)
	return p
}

func (p *platform) URL() string { return "http://" + p.addr + "/api/queues/ingest" }

func (p *platform) serve(ln net.Listener) {
	srv := &http.Server{Handler: http.HandlerFunc(p.handle)}
	p.mu.Lock()
	p.srv = srv
	p.mu.Unlock()
	go srv.Serve(ln)
}

func (p *platform) Down() {
	p.mu.Lock()
	srv := p.srv
	p.srv = nil
	p.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
}

func (p *platform) Up(t *testing.T) {
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ {
		ln, err = net.Listen("tcp", p.addr)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("platform up: %v", err)
	}
	p.serve(ln)
}

func (p *platform) handle(w http.ResponseWriter, r *http.Request) {
	compressed, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	req := request{At: time.Now(), Header: r.Header.Clone(), CompressedLen: len(compressed)}
	raw := compressed
	if r.Header.Get("Content-Encoding") == "gzip" {
		req.Gzipped = true
		zr, err := gzip.NewReader(bytes.NewReader(compressed))
		if err == nil {
			raw, err = io.ReadAll(io.LimitReader(zr, 4<<20))
		}
		if err != nil {
			req.DecodeErr = err
		}
	}
	req.Raw = raw
	if err := json.Unmarshal(raw, &req.Map); err != nil && req.DecodeErr == nil {
		req.DecodeErr = err
	}
	if err := json.Unmarshal(raw, &req.Batch); err != nil && req.DecodeErr == nil {
		req.DecodeErr = err
	}
	if req.DecodeErr == nil {
		var withKeys struct {
			Jobs []map[string]json.RawMessage `json:"jobs"`
		}
		json.Unmarshal(raw, &withKeys)
		for i := range req.Batch.Jobs {
			req.Batch.Jobs[i].rawKeys = map[string]bool{}
			for k := range withKeys.Jobs[i] {
				req.Batch.Jobs[i].rawKeys[k] = true
			}
		}
	}
	req.BatchID = req.Batch.BatchID

	p.mu.Lock()
	n := len(p.reqs)
	code, delay := p.respond(n, req.BatchID)
	req.Code = code
	p.reqs = append(p.reqs, req)
	release, hold := p.release, p.hold
	p.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	// Like the real platform: every answer is {"status","message"}; a 422
	// names the field (revision 3 item 16).
	message := fmt.Sprintf("fake platform %d", code)
	if code == http.StatusUnprocessableEntity {
		message = "Invalid payload: batch_id."
	}
	status := "error"
	if code < 300 {
		status = "success"
	}
	answer := map[string]any{"status": status, "message": message}
	if release != "" {
		answer["release"], answer["hold"] = release, hold
	}
	body, _ := json.Marshal(answer)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(body)
}

func (p *platform) Requests() []request {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]request(nil), p.reqs...)
}

// Stored returns one request per batch_id that got a 2xx, like the platform's
// at-most-once store.
func (p *platform) Stored() []request {
	seen := map[string]bool{}
	var out []request
	for _, r := range p.Requests() {
		if r.Code >= 200 && r.Code < 300 && !seen[r.BatchID] {
			seen[r.BatchID] = true
			out = append(out, r)
		}
	}
	return out
}

// checkBatches validates every received body against the schema and the
// header/size rules of section 3.
func checkBatches(t *testing.T, scenario string, reqs []request, token string) {
	t.Helper()
	bad, badHdr := []string{}, []string{}
	for i, r := range reqs {
		if r.DecodeErr != nil {
			bad = append(bad, fmt.Sprintf("#%d decode: %v", i, r.DecodeErr))
			continue
		}
		var inst any
		json.Unmarshal(r.Raw, &inst)
		if err := batchSchema.Validate(inst); err != nil {
			bad = append(bad, fmt.Sprintf("#%d: %v", i, err))
		}
		if len(r.Raw) > maxBodyBytes {
			bad = append(bad, fmt.Sprintf("#%d: body %d bytes > 256 KB", i, len(r.Raw)))
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			badHdr = append(badHdr, fmt.Sprintf("#%d auth", i))
		}
		if r.Header.Get("Content-Type") != "application/json" {
			badHdr = append(badHdr, fmt.Sprintf("#%d content-type %q", i, r.Header.Get("Content-Type")))
		}
	}
	rec.check(t, "batch.schema["+scenario+"]", len(reqs) > 0 && len(bad) == 0, "%d bodies validated against protocol/v1-batch.schema.json; problems=%v", len(reqs), bad)
	rec.check(t, "batch.headers["+scenario+"]", len(reqs) > 0 && len(badHdr) == 0, "%d requests; problems=%v", len(reqs), badHdr)
}

// ---------------------------------------------------------------- manager

type fakeEvent struct {
	Event  string   `json:"event"`
	Pid    int      `json:"pid"`
	Ppid   int      `json:"ppid"`
	Argv   []string `json:"argv"`
	Cwd    string   `json:"cwd"`
	Socket string   `json:"socket"`
	Mode   string   `json:"mode"`
	TimeMs int64    `json:"time_ms"`
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type mgrOpts struct {
	platformURL string
	mode        string
	interval    int
	watch       []string
	flags       []string
	consoleRel  bool   // console = ["./bin/app"] inside project_dir
	socket      string // override socket path
	skipStart   bool
	env         []string // extra environment of the manager and its children
}

type manager struct {
	t        *testing.T
	scenario string
	dir      string
	project  string
	sock     string
	cfgPath  string
	control  string
	fakeLog  string
	token    string
	cfg      map[string]any
	flags    []string
	env      []string
	cmd      *exec.Cmd
	stderr   *lockedBuffer
	done     chan struct{}
	exitCode int
	exitAt   time.Time
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// tempDir is short on purpose: unix socket paths are limited to ~104 bytes.
func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "dq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func newManager(t *testing.T, scenario string, o mgrOpts) *manager {
	t.Helper()
	dir := tempDir(t)
	m := &manager{
		t: t, scenario: scenario, dir: dir,
		project: filepath.Join(dir, "p"),
		sock:    filepath.Join(dir, "q.sock"),
		cfgPath: filepath.Join(dir, "cfg.json"),
		control: filepath.Join(dir, "control"),
		fakeLog: filepath.Join(dir, "fake.log"),
		token:   "tok-" + randHex(16),
		stderr:  &lockedBuffer{},
	}
	if o.socket != "" {
		m.sock = o.socket
	}
	os.MkdirAll(filepath.Join(m.project, "bin"), 0o755)
	console := []any{binConsole}
	if o.consoleRel {
		data, err := os.ReadFile(binConsole)
		if err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(m.project, "bin", "app"), data, 0o755)
		console = []any{"./bin/app"}
	}
	if o.interval == 0 {
		o.interval = 1
	}
	if o.mode == "" {
		o.mode = "normal"
	}
	watch := []any{}
	for _, w := range o.watch {
		watch = append(watch, w)
	}
	m.cfg = map[string]any{
		"project_dir": m.project, "runtime": "php", "console": console,
		"socket": m.sock, "endpoint": o.platformURL, "token": m.token,
		"stats_interval": o.interval, "watch": watch,
	}
	m.writeConfig(m.cfg)
	m.setMode(o.mode)
	m.env = o.env
	m.flags = append(append([]string{}, fastFlags...), o.flags...)
	if !o.skipStart {
		m.start()
	}
	t.Cleanup(m.cleanup)
	return m
}

func (m *manager) writeConfig(cfg map[string]any) {
	b, _ := json.Marshal(cfg)
	if err := os.WriteFile(m.cfgPath, b, 0o600); err != nil {
		m.t.Fatal(err)
	}
}

func (m *manager) setMode(mode string) {
	os.WriteFile(m.control, []byte(mode), 0o644)
}

func (m *manager) start() {
	args := append([]string{"--config", m.cfgPath}, m.flags...)
	cmd := exec.Command(binManager, args...)
	cmd.Env = append(os.Environ(), "FAKE_CONTROL="+m.control, "FAKE_LOG="+m.fakeLog)
	cmd.Env = append(cmd.Env, m.env...)
	cmd.Stderr = m.stderr
	cmd.Stdout = m.stderr
	if err := cmd.Start(); err != nil {
		m.t.Fatal(err)
	}
	m.cmd = cmd
	m.done = make(chan struct{})
	go func() {
		cmd.Wait()
		m.exitAt = time.Now()
		m.exitCode = cmd.ProcessState.ExitCode()
		close(m.done)
	}()
}

func (m *manager) alive() bool {
	select {
	case <-m.done:
		return false
	default:
		return true
	}
}

func (m *manager) signal(sig syscall.Signal) {
	if m.cmd != nil && m.cmd.Process != nil {
		m.cmd.Process.Signal(sig)
	}
}

// stop sends SIGTERM and waits; returns elapsed time and whether it exited.
func (m *manager) stop(timeout time.Duration) (time.Duration, bool) {
	begin := time.Now()
	m.signal(syscall.SIGTERM)
	select {
	case <-m.done:
		return m.exitAt.Sub(begin), true
	case <-time.After(timeout):
		return time.Since(begin), false
	}
}

func (m *manager) cleanup() {
	if m.cmd != nil && m.alive() {
		m.cmd.Process.Kill()
		<-m.done
	}
	for _, e := range m.events("") { // stats children and grandchildren
		if pidAlive(e.Pid) {
			syscall.Kill(e.Pid, syscall.SIGKILL)
		}
	}
	log := m.stderr.String()
	rec.check(m.t, "log.no_token["+m.scenario+"]", !strings.Contains(log, m.token) && !strings.Contains(log, "Bearer"), "manager log (%d bytes) contains neither the token nor a Bearer header", len(log))
	if raceBuild {
		rec.check(m.t, "race.manager["+m.scenario+"]", !strings.Contains(log, "DATA RACE"), "race-enabled manager reported no data race")
	}
	if m.t.Failed() {
		m.t.Logf("manager log (%s):\n%s", m.scenario, tail(log, 4000))
	}
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

func (m *manager) events(kind string) []fakeEvent {
	f, err := os.Open(m.fakeLog)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []fakeEvent
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e fakeEvent
		if json.Unmarshal(sc.Bytes(), &e) == nil && (kind == "" || e.Event == kind) {
			out = append(out, e)
		}
	}
	return out
}

func (m *manager) pid() int { return m.cmd.Process.Pid }

// ---------------------------------------------------------------- process helpers

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return cond()
}

// pidAlive is false for a missing or zombie process.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if runtime.GOOS == "linux" {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return false
		}
		s := string(b)
		i := strings.LastIndexByte(s, ')')
		return i < 0 || i+2 >= len(s) || s[i+2] != 'Z'
	}
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return false
	}
	return !strings.HasPrefix(strings.TrimSpace(string(out)), "Z")
}

// rssKB returns the resident set size of pid in KiB.
func rssKB(pid int) int64 {
	if runtime.GOOS == "linux" {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		if err != nil {
			return -1
		}
		for _, l := range strings.Split(string(b), "\n") {
			if v, ok := strings.CutPrefix(l, "VmRSS:"); ok {
				n, _ := strconv.ParseInt(strings.Fields(v)[0], 10, 64)
				return n
			}
		}
		return -1
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return -1
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	return n
}

// cpuTime returns user+system CPU time consumed by pid.
func cpuTime(pid int) time.Duration {
	if runtime.GOOS == "linux" {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return -1
		}
		s := string(b)
		f := strings.Fields(s[strings.LastIndexByte(s, ')')+2:])
		// f[0] is state (field 3); utime is field 14, stime field 15.
		ut, _ := strconv.ParseInt(f[11], 10, 64)
		st, _ := strconv.ParseInt(f[12], 10, 64)
		return time.Duration(ut+st) * 10 * time.Millisecond // CLK_TCK = 100 on Linux
	}
	out, err := exec.Command("ps", "-o", "time=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return -1
	}
	// [hh:]mm:ss.cc
	parts := strings.Split(strings.TrimSpace(string(out)), ":")
	var d time.Duration
	for _, p := range parts {
		v, _ := strconv.ParseFloat(p, 64)
		d = d*60 + time.Duration(v*float64(time.Second))
	}
	return d
}

// ---------------------------------------------------------------- worker

type sendResult struct {
	OK     int            `json:"ok"`
	Err    int            `json:"err"`
	Errors map[string]int `json:"errors"`
}

func runWorker(t *testing.T, args ...string) sendResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, binWorker, args...).Output()
	if err != nil {
		t.Fatalf("fakeworker %v: %v", args, err)
	}
	var r sendResult
	if err := json.Unmarshal(out, &r); err != nil {
		t.Fatalf("fakeworker output %q: %v", out, err)
	}
	return r
}

// sendEvents writes events (already-encoded datagrams) to a file and sends them.
func sendRaw(t *testing.T, sock string, datagrams [][]byte) sendResult {
	t.Helper()
	f, err := os.CreateTemp("", "dgrams")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(f.Name())
	for _, d := range datagrams {
		f.Write(d)
		f.Write([]byte{'\n'})
	}
	f.Close()
	return runWorker(t, "-socket", sock, "-mode", "raw", "-retry-eagain", "-file", f.Name())
}

type ev struct {
	conn, queue, job, outcome string
	dur                       int64
	wait, mem                 *int64
}

func i64(v int64) *int64 { return &v }

func (e ev) encode() []byte {
	m := map[string]any{
		"v": 1, "type": "job", "ts": time.Now().Unix(), "runtime": "php",
		"connection": e.conn, "queue": e.queue, "job": e.job,
		"outcome": e.outcome, "duration_ms": e.dur, "attempt": 1, "exception": nil, "pid": 4242,
	}
	if e.wait != nil {
		m["wait_ms"] = *e.wait
	}
	if e.mem != nil {
		m["memory_peak_bytes"] = *e.mem
	}
	b, _ := json.Marshal(m)
	return b
}

func encodeAll(evs []ev) [][]byte {
	out := make([][]byte, len(evs))
	for i, e := range evs {
		out[i] = e.encode()
	}
	return out
}

type key struct{ conn, queue, job string }

type totals struct {
	succeeded, failed, released, discarded, durSum, durMax, waitSum, waitCount, waitMax, memMax int64
	buckets                                                                                     [8]int64
}

func sumJobs(reqs []request) (map[key]*totals, int64) {
	out := map[key]*totals{}
	var dropped int64
	for _, r := range reqs {
		dropped += r.Batch.Status.DroppedEvents
		for _, j := range r.Batch.Jobs {
			k := key{j.Connection, j.Queue, j.Job}
			t := out[k]
			if t == nil {
				t = &totals{}
				out[k] = t
			}
			t.succeeded += j.Succeeded
			t.failed += j.Failed
			t.released += j.Released
			t.discarded += j.Discarded
			t.durSum += j.DurSum
			t.durMax = max(t.durMax, j.DurMax)
			for i := range 8 {
				t.buckets[i] += j.Buckets[i]
			}
			if j.WaitSum != nil {
				t.waitSum += *j.WaitSum
				t.waitCount += *j.WaitCount
				t.waitMax = max(t.waitMax, *j.WaitMax)
			}
			if j.MemMax != nil {
				t.memMax = max(t.memMax, *j.MemMax)
			}
		}
	}
	return out, dropped
}

func totalEvents(reqs []request) int64 {
	var n int64
	for _, r := range reqs {
		for _, j := range r.Batch.Jobs {
			n += j.total()
		}
	}
	return n
}
