package ship

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

// Options tune a Shipper.
type Options struct {
	RetryMin    time.Duration // first retry delay; doubles per attempt
	RetryMax    time.Duration
	AuthRetry   time.Duration // pause after a 401
	HTTPTimeout time.Duration
	MaxBatches  int           // buffered batches (oldest evicted beyond this)
	MaxBytes    int           // buffered body bytes (oldest evicted beyond this)
	MaxAge      time.Duration // a batch older than this is dropped, never sent
	UserAgent   string
	Log         *slog.Logger
	// OnDrop is told how many job events and rejected_events a batch that
	// will never be delivered carried (evicted, refused with 401/413/422, aged
	// out), so they are reported in a later batch (revision 3 item 17).
	OnDrop func(events, rejected int64)
	// OnReply is told about every answer that names the live release or was a
	// success.
	OnReply func(Reply)
}

// Reply is what the platform's answer says besides its code. Release is empty
// when it says nothing about releases (an older platform, or nothing to follow).
type Reply struct {
	Message string `json:"message"`
	Release string `json:"release"`
	Hold    bool   `json:"hold"` // take no jobs on another release
}

const (
	maxRetryAfter  = 10 * time.Minute
	drainRetryWait = 200 * time.Millisecond
	maxRespRead    = 64 * 1024
	// maxLastError is the longest status.last_error sent (the platform keeps 300).
	maxLastError = 200
)

// Shipper posts items in order. The head of the queue is retried until it is
// answered with something other than "retry"; new items queue behind it.
type Shipper struct {
	opts   Options
	client *http.Client
	wake   chan struct{}

	mu        sync.Mutex
	queue     []*Item
	bytes     int
	inFlight  *Item
	endpoint  string
	token     string
	lastErr   *string
	notBefore time.Time
	attempts  int
}

// New returns a Shipper for endpoint/token.
func New(endpoint, token string, opts Options) *Shipper {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 2
	tr.MaxIdleConnsPerHost = 2
	tr.IdleConnTimeout = 90 * time.Second
	return &Shipper{
		opts: opts,
		client: &http.Client{
			Transport: tr,
			// Never follow redirects: the Authorization header must not go elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		wake:     make(chan struct{}, 1),
		endpoint: endpoint,
		token:    token,
	}
}

// SetTarget switches endpoint and token (config reload).
func (s *Shipper) SetTarget(endpoint, token string) {
	s.mu.Lock()
	s.endpoint, s.token = endpoint, token
	s.notBefore = time.Time{}
	s.mu.Unlock()
	s.poke()
}

// LastError is the most recent send problem since the last success.
func (s *Shipper) LastError() *string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}

// Pending returns the number of buffered items.
func (s *Shipper) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue)
}

func (s *Shipper) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Enqueue appends items, evicting the oldest (never the one in flight) while
// the buffer is over its limits.
func (s *Shipper) Enqueue(items ...*Item) {
	var evicted []*Item
	s.mu.Lock()
	for _, it := range items {
		s.queue = append(s.queue, it)
		s.bytes += len(it.Body)
	}
	for len(s.queue) > 1 && (len(s.queue) > s.opts.MaxBatches || s.bytes > s.opts.MaxBytes) {
		i := 0
		if s.queue[0] == s.inFlight {
			i = 1
		}
		victim := s.queue[i]
		s.queue = slices.Delete(s.queue, i, i+1)
		s.bytes -= len(victim.Body)
		evicted = append(evicted, victim)
	}
	s.mu.Unlock()
	var events, rejected int64
	for _, v := range evicted {
		events += v.Events
		rejected += v.Rejected
	}
	if len(evicted) > 0 {
		s.opts.Log.Warn("batch buffer full, dropped oldest batches", "batches", len(evicted), "job_events", events)
		s.dropped(events, rejected)
	}
	s.poke()
}

func (s *Shipper) dropped(events, rejected int64) {
	if s.opts.OnDrop != nil && (events > 0 || rejected > 0) {
		s.opts.OnDrop(events, rejected)
	}
}

// Run sends until ctx is cancelled.
func (s *Shipper) Run(ctx context.Context) {
	for {
		s.mu.Lock()
		var head *Item
		if len(s.queue) > 0 {
			head = s.queue[0]
		}
		wait := time.Until(s.notBefore)
		s.mu.Unlock()

		if head == nil || wait > 0 {
			var timer *time.Timer
			var fire <-chan time.Time
			if head != nil {
				timer = time.NewTimer(wait)
				fire = timer.C
			}
			select {
			case <-ctx.Done():
			case <-s.wake:
			case <-fire:
			}
			if timer != nil {
				timer.Stop()
			}
			if ctx.Err() != nil {
				return
			}
			continue
		}
		s.sendOne(ctx, head)
		if ctx.Err() != nil {
			return
		}
	}
}

// Drain makes a last attempt to send everything buffered, in order, until
// the buffer is empty or ctx expires. Call after Run returned.
func (s *Shipper) Drain(ctx context.Context) {
	for ctx.Err() == nil {
		s.mu.Lock()
		if len(s.queue) == 0 {
			s.mu.Unlock()
			return
		}
		head := s.queue[0]
		s.mu.Unlock()
		if retry := s.sendOne(ctx, head); retry {
			select {
			case <-ctx.Done():
			case <-time.After(drainRetryWait):
			}
		}
	}
	s.mu.Lock()
	left := len(s.queue)
	s.mu.Unlock()
	if left > 0 {
		s.opts.Log.Warn("shutdown: batches not delivered before the deadline", "batches", left)
	}
}

// sendOne posts head once and applies the response table. It reports
// whether the item stays queued for a retry.
func (s *Shipper) sendOne(ctx context.Context, head *Item) (retry bool) {
	if s.opts.MaxAge > 0 && time.Since(head.Built) > s.opts.MaxAge {
		// The platform no longer recognises a batch_id this old; re-sending it
		// could count it twice (revision 3 item 14).
		s.mu.Lock()
		s.remove(head)
		s.mu.Unlock()
		s.opts.Log.Warn("batch too old to send; dropped", "batch_id", head.ID, "job_events", head.Events)
		s.dropped(head.Events, head.Rejected)
		return false
	}
	s.mu.Lock()
	endpoint, token := s.endpoint, s.token
	s.inFlight = head
	s.mu.Unlock()

	code, retryAfter, reply, err := s.post(ctx, endpoint, token, head)

	s.mu.Lock()
	s.inFlight = nil
	if err != nil && ctx.Err() != nil {
		s.mu.Unlock()
		return true // shutting down; not the platform's fault
	}
	retry, logIt := s.apply(head, code, retryAfter, reply.Message, err)
	s.mu.Unlock()
	logIt() // never log while holding the lock
	if s.opts.OnReply != nil && err == nil && (reply.Release != "" || code >= 200 && code < 300) {
		s.opts.OnReply(reply)
	}
	if !retry && err == nil && code >= 400 {
		s.dropped(head.Events, head.Rejected) // refused: never delivered
	}
	return retry
}

// apply records the outcome of one attempt. Caller holds s.mu. It returns
// whether the item stays queued, and the log call to make after unlocking.
func (s *Shipper) apply(head *Item, code int, retryAfter time.Duration, message string, err error) (bool, func()) {
	now := time.Now()
	var msg string
	switch {
	case err != nil:
		msg = "platform unreachable"
		var te interface{ Timeout() bool }
		if errors.As(err, &te) && te.Timeout() {
			msg = "platform timeout"
		}
	case code >= 200 && code < 300:
		s.remove(head)
		s.attempts = 0
		s.lastErr = nil
		s.notBefore = time.Time{}
		return false, func() {}
	case code == http.StatusUnauthorized:
		s.remove(head)
		s.attempts = 0
		msg = "platform answered 401: queue token rejected"
		s.lastErr = &msg
		s.notBefore = now.Add(s.opts.AuthRetry)
		wait := s.opts.AuthRetry.String()
		return false, func() {
			s.opts.Log.Error("platform rejected the queue token; batch dropped", "batch_id", head.ID, "status", code, "next_attempt_in", wait)
		}
	case code >= 400 && code < 500 && code != http.StatusTooManyRequests:
		s.remove(head)
		s.attempts = 0
		msg = fmt.Sprintf("platform answered %d: batch dropped", code)
		if code == http.StatusUnprocessableEntity && message != "" {
			// The platform names the offending field (revision 3 item 16).
			msg = clip(fmt.Sprintf("platform answered 422: %s", message), maxLastError)
		}
		s.lastErr = &msg
		return false, func() { s.opts.Log.Error("platform refused batch; dropped", "batch_id", head.ID, "status", code) }
	default: // 429, 5xx, 1xx/3xx
		msg = fmt.Sprintf("platform answered %d", code)
	}
	s.attempts++
	attempt := s.attempts
	delay := s.opts.RetryMin
	for i := 1; i < attempt && delay < s.opts.RetryMax; i++ {
		delay *= 2
	}
	delay = min(delay, s.opts.RetryMax)
	if retryAfter > delay {
		delay = min(retryAfter, maxRetryAfter)
	}
	s.notBefore = now.Add(delay)
	s.lastErr = &msg
	return true, func() {
		s.opts.Log.Warn("batch send failed; will retry", "batch_id", head.ID, "reason", msg, "attempt", attempt, "retry_in", delay.String())
	}
}

func (s *Shipper) remove(it *Item) {
	if i := slices.Index(s.queue, it); i >= 0 {
		s.queue = slices.Delete(s.queue, i, i+1)
		s.bytes -= len(it.Body)
	}
}

func (s *Shipper) post(ctx context.Context, endpoint, token string, it *Item) (int, time.Duration, Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.HTTPTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(it.Body))
	if err != nil {
		return 0, 0, Reply{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", s.opts.UserAgent)
	if it.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, 0, Reply{}, err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxRespRead))
	resp.Body.Close()
	var retryAfter time.Duration
	if v, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && v > 0 {
		retryAfter = time.Duration(v) * time.Second
	}
	var reply Reply
	if json.Unmarshal(body, &reply) != nil {
		reply.Release = ""
	}
	return resp.StatusCode, retryAfter, reply, nil
}

// clip cuts s to n characters and replaces control characters.
func clip(s string, n int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}
