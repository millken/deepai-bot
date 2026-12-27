package notify

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// Kinds are the event kinds a desktop notification can be filtered by.
var Kinds = []string{"turn", "schedule", "workflow", "swarm"}

// Config is persisted at <home>/notify.json and shared by every daemon
// instance, so one switch affects all of them.
type Config struct {
	Enabled bool     `json:"enabled"`
	Kinds   []string `json:"kinds,omitempty"`
	Updated string   `json:"updated,omitempty"`
}

// ValidKinds reports whether every entry is a known kind.
func ValidKinds(kinds []string) bool {
	for _, k := range kinds {
		if !kindAllowed(Kinds, k) {
			return false
		}
	}
	return true
}

// EffectiveKinds returns the kinds that actually notify (empty = all).
func (c Config) EffectiveKinds() []string {
	if len(c.Kinds) == 0 {
		return Kinds
	}
	return c.Kinds
}

// Store reads and writes Config under dir atomically.
type Store struct {
	dir string
}

// NewStore returns a Store rooted at dir (typically the deck home).
func NewStore(dir string) *Store { return &Store{dir: dir} }

// Path is the config file location.
func (s *Store) Path() string { return filepath.Join(s.dir, "notify.json") }

// Load returns the persisted config, or a zero config when absent or invalid.
func (s *Store) Load() Config {
	var cfg Config
	data, err := os.ReadFile(s.Path())
	if err != nil || json.Unmarshal(data, &cfg) != nil {
		return Config{}
	}
	if !ValidKinds(cfg.Kinds) {
		cfg.Kinds = nil
	}
	return cfg
}

var errUnknownKind = errors.New("unknown notification kind")

// Save validates and persists cfg with an Updated timestamp.
func (s *Store) Save(cfg Config) error {
	if !ValidKinds(cfg.Kinds) {
		return errUnknownKind
	}
	cfg.Updated = time.Now().UTC().Format(time.RFC3339)
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.Path() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.Path())
}

// Watch polls the file every interval and calls onChange when the on-disk
// config differs from the last observed one, so a toggle from the CLI takes
// effect in a running daemon without a restart. Stops when done is closed.
func (s *Store) Watch(done <-chan struct{}, interval time.Duration, onChange func(Config)) {
	last := s.Load()
	onChange(last)
	if interval <= 0 {
		interval = 5 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
			cur := s.Load()
			if cur.Updated != last.Updated || cur.Enabled != last.Enabled {
				last = cur
				onChange(cur)
			}
		}
	}
}
