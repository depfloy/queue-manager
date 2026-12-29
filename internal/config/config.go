// Package config loads and validates the manager's JSON config file
// (wire protocol section 4).
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/depfloy/queue-manager/internal/proto"
)

// Config is the file described in section 4. Unknown fields are ignored.
type Config struct {
	ProjectDir    string   `json:"project_dir"`
	Runtime       string   `json:"runtime"`
	Console       []string `json:"console"`
	Socket        string   `json:"socket"`
	Endpoint      string   `json:"endpoint"`
	Token         string   `json:"token"`
	StatsInterval int      `json:"-"`
	Watch         []string `json:"watch"`
	// Pools are validated one by one (pool.Parse), not here: a bad pool must
	// not keep the manager from starting.
	Pools           []json.RawMessage `json:"pools"`
	MemoryReserveMB int               `json:"memory_reserve_mb"`
	// FollowRelease: this server gets its releases from another one. Its
	// workers start once the platform said which release is live.
	FollowRelease bool `json:"follow_release"`
}

const (
	defaultStatsInterval = 5
	maxStatsInterval     = 3600
	// maxSocketPath is the smallest sun_path limit we run on (macOS 104, Linux 108).
	maxSocketPath = 103
	maxFileBytes  = 1 << 20
)

var watchPattern = regexp.MustCompile(`^([^:,\s]+:)?[^:,\s]+$`)

// Load reads and validates the file. Errors never contain the token.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()
	var file struct {
		Config
		StatsInterval *int `json:"stats_interval"`
	}
	dec := json.NewDecoder(&limitedReader{f: f, left: maxFileBytes})
	if err := dec.Decode(&file); err != nil {
		return nil, fmt.Errorf("parse config %s: invalid JSON", path)
	}
	c := file.Config
	c.StatsInterval = defaultStatsInterval
	if file.StatsInterval != nil {
		c.StatsInterval = *file.StatsInterval
	}
	if err := c.validate(); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return &c, nil
}

func (c *Config) validate() error {
	if c.ProjectDir == "" || !filepath.IsAbs(c.ProjectDir) {
		return errors.New("project_dir must be an absolute path")
	}
	if !slices.Contains(proto.Runtimes, c.Runtime) {
		return fmt.Errorf("runtime must be one of %v", proto.Runtimes)
	}
	if len(c.Console) == 0 || c.Console[0] == "" {
		return errors.New("console must be a non-empty argv prefix")
	}
	if c.Socket == "" || !filepath.IsAbs(c.Socket) {
		return errors.New("socket must be an absolute path")
	}
	if len(c.Socket) > maxSocketPath {
		return fmt.Errorf("socket path is %d bytes; unix sockets allow at most %d", len(c.Socket), maxSocketPath)
	}
	if c.Token == "" {
		return errors.New("token is required")
	}
	if c.StatsInterval < 1 || c.StatsInterval > maxStatsInterval {
		return fmt.Errorf("stats_interval must be 1..%d seconds", maxStatsInterval)
	}
	if c.MemoryReserveMB < 0 {
		return errors.New("memory_reserve_mb must not be negative")
	}
	for _, w := range c.Watch {
		if !watchPattern.MatchString(w) {
			return fmt.Errorf("watch entry %q must look like connection:queue or queue", w)
		}
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" {
		return errors.New("endpoint must be an absolute URL")
	}
	switch u.Scheme {
	case "https":
	case "http":
		// Plain HTTP would send the token in clear text; allow it only on loopback.
		ip := net.ParseIP(u.Hostname())
		if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return errors.New("endpoint must use https (http is accepted only for loopback hosts)")
		}
	default:
		return errors.New("endpoint must use https")
	}
	if u.User != nil {
		return errors.New("endpoint must not carry credentials; use token")
	}
	return nil
}

type limitedReader struct {
	f    *os.File
	left int
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.left <= 0 {
		return 0, errors.New("config file too large")
	}
	if len(p) > l.left {
		p = p[:l.left]
	}
	n, err := l.f.Read(p)
	l.left -= n
	return n, err
}
