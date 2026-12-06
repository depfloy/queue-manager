// Command fakeworker stands in for the app's queue workers: it sends job
// events as unix datagrams the way the language layer does (non-blocking,
// best effort) and prints {"ok":N,"err":M} counting sends the kernel accepted.
//
//	-mode raw   -file F          each line of F is sent as one datagram
//	-mode flood -n N -keys K     N valid events spread over K job names
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"syscall"
	"time"
)

func main() {
	socket := flag.String("socket", "", "socket path")
	mode := flag.String("mode", "raw", "raw | flood")
	file := flag.String("file", "", "raw: file with one datagram per line")
	n := flag.Int("n", 1000, "flood: events")
	keys := flag.Int("keys", 10, "flood: distinct job names")
	paceEvery := flag.Int("pace-every", 0, "flood: sleep after this many sends (0 = never)")
	paceSleep := flag.Duration("pace-sleep", time.Millisecond, "flood: sleep length")
	retry := flag.Bool("retry-eagain", false, "raw: retry a send the kernel refused with EAGAIN/ENOBUFS (deterministic tests)")
	flag.Parse()

	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_DGRAM, 0)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer syscall.Close(fd)
	if err := syscall.Connect(fd, &syscall.SockaddrUnix{Name: *socket}); err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(2)
	}
	if err := syscall.SetNonblock(fd, true); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ok, failed := 0, 0
	errs := map[string]int{}
	send := func(b []byte) {
		for tries := 0; *retry && tries < 2000; tries++ {
			if _, err := syscall.Write(fd, b); err == nil {
				ok++
				return
			} else if err != syscall.EAGAIN && err != syscall.ENOBUFS {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := syscall.Write(fd, b); err != nil {
			failed++
			errs[err.Error()]++
			return
		}
		ok++
	}

	switch *mode {
	case "raw":
		f, err := os.Open(*file)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			send(append([]byte(nil), sc.Bytes()...))
		}
		f.Close()
	case "flood":
		for i := 0; i < *n; i++ {
			ev, _ := json.Marshal(map[string]any{
				"v": 1, "type": "job", "ts": time.Now().Unix(), "runtime": "php",
				"connection": "redis", "queue": "default",
				"job":         fmt.Sprintf("App\\Jobs\\Flood%05d", i%*keys),
				"outcome":     "succeeded",
				"duration_ms": i % 500, "attempt": 1, "pid": os.Getpid(),
			})
			send(ev)
			if *paceEvery > 0 && i%*paceEvery == *paceEvery-1 {
				time.Sleep(*paceSleep)
			}
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown mode")
		os.Exit(2)
	}
	out, _ := json.Marshal(map[string]any{"ok": ok, "err": failed, "errors": errs})
	fmt.Println(string(out))
}
