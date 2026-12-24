// Command fakeconsole stands in for the app console running
// `depfloy:queue-stats --interval=N`. It is steered at runtime by a control
// file (env FAKE_CONTROL) holding one mode word, and appends one JSON line per
// lifecycle event to FAKE_LOG so the E2E can see pid, argv, cwd and env.
//
// Modes: normal, garbage, crash, exit0, hang, silent.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func logEvent(event string, extra map[string]any) {
	path := os.Getenv("FAKE_LOG")
	if path == "" {
		return
	}
	cwd, _ := os.Getwd()
	rec := map[string]any{
		"event":   event,
		"pid":     os.Getpid(),
		"ppid":    os.Getppid(),
		"argv":    os.Args,
		"cwd":     cwd,
		"socket":  os.Getenv("DEPFLOY_QUEUE_SOCKET"),
		"time_ms": time.Now().UnixMilli(),
	}
	for k, v := range extra {
		rec[k] = v
	}
	line, _ := json.Marshal(rec)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	f.Write(append(line, '\n'))
}

func mode() string {
	b, err := os.ReadFile(os.Getenv("FAKE_CONTROL"))
	if err != nil {
		return "normal"
	}
	return strings.TrimSpace(string(b))
}

func interval() time.Duration {
	for _, a := range os.Args[1:] {
		if v, ok := strings.CutPrefix(a, "--interval="); ok {
			n, err := strconv.Atoi(v)
			if err == nil && n > 0 {
				return time.Duration(n) * time.Second
			}
		}
	}
	return 5 * time.Second
}

func snapshot(tick int) []byte {
	if os.Getenv("FAKE_QDIR") != "" {
		return diskSnapshot()
	}
	line, _ := json.Marshal(map[string]any{
		"v": 1, "type": "snapshot", "ts": time.Now().Unix(), "runtime": "php",
		"layer_version": "0.1.0", "framework_version": "12.64.0",
		"queues": []map[string]any{
			{"connection": "redis", "driver": "redis", "queue": "default",
				"pending": tick, "delayed": 1, "reserved": 2, "oldest_pending_age_ms": 1000 + tick, "supported": true},
			{"connection": "sqs", "driver": "sqs", "queue": "emails",
				"pending": 7, "delayed": 0, "reserved": 0, "oldest_pending_age_ms": nil, "approximate": true, "supported": true},
			{"connection": "sync", "driver": "sync", "queue": "default", "supported": false,
				"reason": "driver has no depth query"},
		},
	})
	return line
}

func main() {
	if os.Getenv("FAKE_GRANDCHILD") == "1" {
		// A helper process the console started; it inherits the console's
		// stdout pipe and process group and does nothing.
		logEvent("grandchild", nil)
		for {
			time.Sleep(time.Hour)
		}
	}
	if len(os.Args) > 2 && os.Args[1] == "queue:work" {
		work()
		return
	}
	start := mode()
	if start == "spawn" {
		gc := exec.Command(os.Args[0])
		gc.Env = append(os.Environ(), "FAKE_GRANDCHILD=1")
		gc.Stdout = os.Stdout
		if err := gc.Start(); err != nil {
			fmt.Fprintln(os.Stderr, "fakeconsole: spawn:", err)
		}
	}
	logEvent("start", map[string]any{"mode": start})
	switch start {
	case "crash":
		time.Sleep(20 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "fakeconsole: crashing on purpose")
		os.Exit(1)
	case "exit0":
		time.Sleep(20 * time.Millisecond)
		os.Exit(0)
	}

	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM, syscall.SIGINT)

	every := interval()
	next := time.Now()
	tick := 0
	for {
		m := mode()
		if m == "hang" {
			signal.Ignore(syscall.SIGTERM, syscall.SIGINT)
			logEvent("hang", nil)
			for {
				time.Sleep(time.Hour)
			}
		}
		select {
		case <-term:
			logEvent("stop", nil)
			os.Exit(0)
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().Before(next) {
			continue
		}
		next = next.Add(every)
		tick++
		out := os.Stdout
		switch m {
		case "silent":
		case "garbage":
			fmt.Fprintln(out, "[2026-12-05 10:00:00] local.INFO: framework log line on stdout")
			fmt.Fprintln(out, "not json at all")
			fmt.Fprintln(out, `{"type":"other","v":1}`)
			fmt.Fprintln(out, `{"v":2,"type":"snapshot","ts":1,"queues":[]}`)
			fmt.Fprintln(out, `[1,2,3]`)
			fmt.Fprintln(out, `{"v":1,"type":"snapshot","ts":"yesterday","queues":"none"}`)
			out.Write([]byte(strings.Repeat("x", 2<<20) + "\n"))
			fmt.Fprintln(os.Stderr, "fakeconsole: diagnostic on stderr", tick)
			out.Write(append(snapshot(tick), '\n'))
		default:
			out.Write(append(snapshot(tick), '\n'))
		}
	}
}
