package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// A small real queue on disk, so pools are tested against work that is
// actually taken, run and finished:
//
//	$FAKE_QDIR/<queue>/pending/<n>     one job; the content is its duration in ms
//	$FAKE_QDIR/<queue>/reserved/<n>    taken by a worker
//	$FAKE_QDIR/<queue>/done/<n>        finished
//	$FAKE_QDIR/<queue>/behaviour       crash | exit12 | deaf | once | loud | child
func qdir(queue, state string) string { return filepath.Join(os.Getenv("FAKE_QDIR"), queue, state) }

func option(name string) string {
	for _, a := range os.Args[1:] {
		if v, ok := strings.CutPrefix(a, "--"+name+"="); ok {
			return v
		}
	}
	return ""
}

func jobs(queue, state string) []string {
	entries, _ := os.ReadDir(qdir(queue, state))
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	slices.Sort(out)
	return out
}

func diskSnapshot() []byte {
	rows := []map[string]any{}
	for _, w := range strings.Split(option("queues"), ",") {
		conn, queue, ok := strings.Cut(w, ":")
		if !ok {
			continue
		}
		pending := jobs(queue, "pending")
		row := map[string]any{"connection": conn, "driver": "redis", "queue": queue, "supported": true,
			"pending": len(pending), "delayed": 0, "reserved": len(jobs(queue, "reserved")), "oldest_pending_age_ms": nil}
		if len(pending) > 0 {
			if st, err := os.Stat(filepath.Join(qdir(queue, "pending"), pending[0])); err == nil {
				row["oldest_pending_age_ms"] = max(0, time.Since(st.ModTime()).Milliseconds())
			}
		}
		rows = append(rows, row)
	}
	line, _ := json.Marshal(map[string]any{"v": 1, "type": "snapshot", "ts": time.Now().Unix(), "runtime": "php",
		"layer_version": "0.2.0", "framework_version": "12.64.0", "queues": rows})
	return line
}

func work() {
	conn := os.Args[2]
	queues := strings.Split(option("queue"), ",")
	first := queues[0]
	b, _ := os.ReadFile(filepath.Join(os.Getenv("FAKE_QDIR"), first, "behaviour"))
	behaviour := strings.TrimSpace(string(b))
	release, _ := os.Readlink(os.Getenv("FAKE_CURRENT"))
	logEvent("work", map[string]any{"queue": first, "release": release, "behaviour": behaviour})

	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	switch behaviour {
	case "crash":
		fmt.Println("SECRET-CRASH-OUTPUT could not connect")
		os.Exit(1)
	case "exit12":
		os.Exit(12)
	case "deaf":
		signal.Ignore(syscall.SIGTERM)
	case "loud":
		go func() {
			for {
				fmt.Println(strings.Repeat("y", 8000))
			}
		}()
	case "child":
		c := exec.Command(os.Args[0])
		c.Env = append(os.Environ(), "FAKE_GRANDCHILD=1")
		c.Start()
	}
	sock, _ := net.Dial("unixgram", os.Getenv("DEPFLOY_QUEUE_SOCKET"))
	stop := func() bool {
		select {
		case <-term:
			return true
		default:
			return false
		}
	}
	for !stop() {
		queue, name := "", ""
		for _, q := range queues {
			for _, n := range jobs(q, "pending") {
				if os.Rename(filepath.Join(qdir(q, "pending"), n), filepath.Join(qdir(q, "reserved"), n)) == nil {
					queue, name = q, n
					break
				}
			}
			if name != "" {
				break
			}
		}
		if name == "" {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		path := filepath.Join(qdir(queue, "reserved"), name)
		body, _ := os.ReadFile(path)
		ms, _ := strconv.Atoi(strings.TrimSpace(string(body)))
		logEvent("job_start", map[string]any{"queue": queue, "job": name})
		begin := time.Now()
		time.Sleep(time.Duration(ms) * time.Millisecond)
		os.Rename(path, filepath.Join(qdir(queue, "done"), name))
		logEvent("job_done", map[string]any{"queue": queue, "job": name})
		if sock != nil {
			ev, _ := json.Marshal(map[string]any{"v": 1, "type": "job", "ts": time.Now().Unix(), "runtime": "php",
				"connection": conn, "queue": queue, "job": "App\\Jobs\\Sim", "outcome": "succeeded",
				"duration_ms": time.Since(begin).Milliseconds(), "attempt": 1, "pid": os.Getpid()})
			sock.Write(ev)
		}
		if behaviour == "once" {
			break
		}
	}
	logEvent("work_stop", map[string]any{"queue": first})
}
