package swarm

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/millken/deepai/pkg/models"
	_ "modernc.org/sqlite"
)

const swarmSQLiteDSNParams = "?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"

const swarmSchemaDDL = `
CREATE TABLE IF NOT EXISTS swarm_settings (
    key         TEXT PRIMARY KEY,
    value_json  TEXT NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS swarms (
    id                         TEXT PRIMARY KEY,
    title                      TEXT NOT NULL DEFAULT '',
    coordinator_session_id     TEXT NOT NULL DEFAULT '',
    bot_id                     TEXT NOT NULL DEFAULT '',
    work_dir                   TEXT NOT NULL DEFAULT '',
    status                     TEXT NOT NULL DEFAULT 'active',
    head_seq                   INTEGER NOT NULL DEFAULT 0,
    disable_findings           INTEGER NOT NULL DEFAULT 0,
    last_reviewer_observed_seq INTEGER NOT NULL DEFAULT 0,
    config_json                TEXT NOT NULL DEFAULT '',
    plan_json                  TEXT NOT NULL DEFAULT '',
    channels_json              TEXT NOT NULL DEFAULT '{}',
    created_at                 INTEGER NOT NULL,
    updated_at                 INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_swarms_session ON swarms(coordinator_session_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_swarms_updated ON swarms(updated_at DESC);

CREATE TABLE IF NOT EXISTS swarm_members (
    swarm_id            TEXT NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    state_json          TEXT NOT NULL,
    native_history_json TEXT NOT NULL DEFAULT '',
    updated_at          INTEGER NOT NULL,
    PRIMARY KEY (swarm_id, name)
);

CREATE TABLE IF NOT EXISTS swarm_messages (
    swarm_id      TEXT NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    seq           INTEGER NOT NULL,
    agent         TEXT NOT NULL,
    channel       TEXT NOT NULL DEFAULT 'main',
    text          TEXT NOT NULL,
    mentions_json TEXT NOT NULL DEFAULT '[]',
    is_all        INTEGER NOT NULL DEFAULT 0,
    channels_json TEXT NOT NULL DEFAULT '[]',
    control_json  TEXT NOT NULL DEFAULT '',
    created_at    INTEGER NOT NULL,
    PRIMARY KEY (swarm_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_swarm_messages_channel ON swarm_messages(swarm_id, channel, seq);

CREATE TABLE IF NOT EXISTS swarm_transcripts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    swarm_id   TEXT NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    member     TEXT NOT NULL,
    kind       TEXT NOT NULL,
    title      TEXT NOT NULL DEFAULT '',
    text       TEXT NOT NULL,
    driver     TEXT NOT NULL DEFAULT '',
    model      TEXT NOT NULL DEFAULT '',
    exit_code  INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_swarm_transcripts_member ON swarm_transcripts(swarm_id, member, id DESC);
`

// SwarmDBPath returns the canonical SQLite database path inside dataDir.
func SwarmDBPath(dataDir string) string {
	return filepath.Join(dataDir, "swarms.db")
}

type sqliteStore struct {
	db *sql.DB
}

type loadedSwarm struct {
	state    *SwarmState
	plan     *Plan
	messages []BoardMessage
}

func openSQLiteStore(dbPath string) (*sqliteStore, error) {
	dbPath = strings.TrimSpace(dbPath)
	if dbPath == "" {
		return nil, errors.New("swarm: dbPath is required")
	}
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("create swarm db dir: %w", err)
		}
	}
	db, err := sql.Open("sqlite", dbPath+swarmSQLiteDSNParams)
	if err != nil {
		return nil, fmt.Errorf("open swarm db: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(swarmSchemaDDL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate swarm db: %w", err)
	}
	return &sqliteStore{db: db}, nil
}

func (s *sqliteStore) close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *sqliteStore) loadConfig() (SwarmConfig, bool, error) {
	var raw string
	err := s.db.QueryRow(`SELECT value_json FROM swarm_settings WHERE key = 'global_config'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return SwarmConfig{}, false, nil
	}
	if err != nil {
		return SwarmConfig{}, false, err
	}
	var cfg SwarmConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return SwarmConfig{}, false, err
	}
	return cfg, true, nil
}

func (s *sqliteStore) saveConfig(cfg SwarmConfig) error {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(
		`INSERT INTO swarm_settings (key, value_json, updated_at) VALUES ('global_config', ?, ?)
		 ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at`,
		string(raw), time.Now().UTC().UnixMilli(),
	)
	return err
}

func (s *sqliteStore) saveSwarm(st *SwarmState, plan *Plan) error {
	var cfgJSON, planJSON string
	if st.Config != nil {
		b, err := json.Marshal(st.Config)
		if err != nil {
			return err
		}
		cfgJSON = string(b)
	}
	if plan != nil {
		b, err := json.Marshal(plan)
		if err != nil {
			return err
		}
		planJSON = string(b)
	}
	chJSON := "{}"
	if len(st.Channels) > 0 {
		b, err := json.Marshal(st.Channels)
		if err != nil {
			return err
		}
		chJSON = string(b)
	}
	disableInt := 0
	if st.DisableFindings {
		disableInt = 1
	}
	createdMs := st.CreatedAt.UTC().UnixMilli()
	updatedMs := st.UpdatedAt.UTC().UnixMilli()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.Exec(
		`INSERT INTO swarms (
			id, title, coordinator_session_id, bot_id, work_dir, status, head_seq,
			disable_findings, last_reviewer_observed_seq, config_json, plan_json,
			channels_json, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			title = excluded.title,
			coordinator_session_id = excluded.coordinator_session_id,
			bot_id = excluded.bot_id,
			work_dir = excluded.work_dir,
			status = excluded.status,
			head_seq = excluded.head_seq,
			disable_findings = excluded.disable_findings,
			last_reviewer_observed_seq = excluded.last_reviewer_observed_seq,
			config_json = excluded.config_json,
			plan_json = excluded.plan_json,
			channels_json = excluded.channels_json,
			updated_at = excluded.updated_at`,
		st.ID, st.Title, st.CoordinatorSessionID, st.BotID, st.WorkDir, st.Status, st.HeadSeq,
		disableInt, st.LastReviewerObservedSeq, cfgJSON, planJSON, chJSON, createdMs, updatedMs,
	)
	if err != nil {
		return err
	}

	for name, mem := range st.Members {
		if mem == nil {
			continue
		}
		mb, err := json.Marshal(mem)
		if err != nil {
			return err
		}
		mUpdated := mem.UpdatedAt.UTC().UnixMilli()
		if mUpdated <= 0 {
			mUpdated = updatedMs
		}
		_, err = tx.Exec(
			`INSERT INTO swarm_members (swarm_id, name, state_json, updated_at)
			 VALUES (?, ?, ?, ?)
			 ON CONFLICT(swarm_id, name) DO UPDATE SET
			 	state_json = excluded.state_json,
			 	updated_at = excluded.updated_at`,
			st.ID, name, string(mb), mUpdated,
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqliteStore) saveMemberHistory(swarmID, memberName string, hist []models.Message) error {
	raw := ""
	if len(hist) > 0 {
		b, err := json.Marshal(hist)
		if err != nil {
			return err
		}
		raw = string(b)
	}
	_, err := s.db.Exec(
		`UPDATE swarm_members SET native_history_json = ?, updated_at = ? WHERE swarm_id = ? AND name = ?`,
		raw, time.Now().UTC().UnixMilli(), swarmID, memberName,
	)
	return err
}

func (s *sqliteStore) loadMemberHistory(swarmID, memberName string) ([]models.Message, error) {
	var raw string
	err := s.db.QueryRow(
		`SELECT native_history_json FROM swarm_members WHERE swarm_id = ? AND name = ?`,
		swarmID, memberName,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var hist []models.Message
	if err := json.Unmarshal([]byte(raw), &hist); err != nil {
		return nil, err
	}
	return hist, nil
}

func (s *sqliteStore) appendMessage(swarmID string, msg BoardMessage) error {
	mentionsJSON := "[]"
	if len(msg.Mentions) > 0 {
		if b, err := json.Marshal(msg.Mentions); err == nil {
			mentionsJSON = string(b)
		}
	}
	chansJSON := "[]"
	if len(msg.Channels) > 0 {
		if b, err := json.Marshal(msg.Channels); err == nil {
			chansJSON = string(b)
		}
	}
	ctrlJSON := ""
	if msg.Control != nil {
		if b, err := json.Marshal(msg.Control); err == nil {
			ctrlJSON = string(b)
		}
	}
	allInt := 0
	if msg.All {
		allInt = 1
	}
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO swarm_messages (
			swarm_id, seq, agent, channel, text, mentions_json, is_all, channels_json, control_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		swarmID, msg.Seq, msg.Agent, ChannelOf(msg.Channel), msg.Text,
		mentionsJSON, allInt, chansJSON, ctrlJSON, msg.Time.UTC().UnixMilli(),
	)
	return err
}

func (s *sqliteStore) loadMessages(swarmID string) ([]BoardMessage, error) {
	rows, err := s.db.Query(
		`SELECT seq, agent, channel, text, mentions_json, is_all, channels_json, control_json, created_at
		 FROM swarm_messages WHERE swarm_id = ? ORDER BY seq ASC`,
		swarmID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []BoardMessage
	for rows.Next() {
		var (
			m            BoardMessage
			mentionsJSON string
			isAll        int
			chansJSON    string
			ctrlJSON     string
			createdMs    int64
		)
		if err := rows.Scan(&m.Seq, &m.Agent, &m.Channel, &m.Text, &mentionsJSON, &isAll, &chansJSON, &ctrlJSON, &createdMs); err != nil {
			return nil, err
		}
		m.All = isAll != 0
		m.Time = time.UnixMilli(createdMs).UTC()
		if mentionsJSON != "" && mentionsJSON != "[]" {
			_ = json.Unmarshal([]byte(mentionsJSON), &m.Mentions)
		}
		if chansJSON != "" && chansJSON != "[]" {
			_ = json.Unmarshal([]byte(chansJSON), &m.Channels)
		}
		if ctrlJSON != "" {
			var ctrl ChannelControl
			if json.Unmarshal([]byte(ctrlJSON), &ctrl) == nil {
				m.Control = &ctrl
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *sqliteStore) loadAllSwarms() ([]loadedSwarm, error) {
	rows, err := s.db.Query(
		`SELECT id, title, coordinator_session_id, bot_id, work_dir, status, head_seq,
		        disable_findings, last_reviewer_observed_seq, config_json, plan_json,
		        channels_json, created_at, updated_at
		 FROM swarms ORDER BY created_at ASC`,
	)
	if err != nil {
		return nil, err
	}
	var items []loadedSwarm
	for rows.Next() {
		var (
			st                        SwarmState
			disableInt                int
			cfgJSON, planJSON, chJSON string
			createdMs, updatedMs      int64
		)
		if err := rows.Scan(
			&st.ID, &st.Title, &st.CoordinatorSessionID, &st.BotID, &st.WorkDir, &st.Status, &st.HeadSeq,
			&disableInt, &st.LastReviewerObservedSeq, &cfgJSON, &planJSON, &chJSON, &createdMs, &updatedMs,
		); err != nil {
			rows.Close()
			return nil, err
		}
		st.DisableFindings = disableInt != 0
		st.CreatedAt = time.UnixMilli(createdMs).UTC()
		st.UpdatedAt = time.UnixMilli(updatedMs).UTC()
		if cfgJSON != "" {
			var cfg SwarmConfig
			if json.Unmarshal([]byte(cfgJSON), &cfg) == nil {
				st.Config = &cfg
			}
		}
		if chJSON != "" {
			_ = json.Unmarshal([]byte(chJSON), &st.Channels)
		}
		st.Members = map[string]*MemberState{}
		var plan *Plan
		if planJSON != "" {
			var p Plan
			if json.Unmarshal([]byte(planJSON), &p) == nil {
				plan = &p
			}
		}
		items = append(items, loadedSwarm{state: &st, plan: plan})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	for i := range items {
		id := items[i].state.ID
		mRows, err := s.db.Query(`SELECT name, state_json FROM swarm_members WHERE swarm_id = ?`, id)
		if err != nil {
			return nil, err
		}
		for mRows.Next() {
			var name, raw string
			if err := mRows.Scan(&name, &raw); err != nil {
				mRows.Close()
				return nil, err
			}
			var mem MemberState
			if json.Unmarshal([]byte(raw), &mem) == nil {
				if mem.Name == "" {
					mem.Name = name
				}
				items[i].state.Members[mem.Name] = &mem
			}
		}
		if err := mRows.Err(); err != nil {
			mRows.Close()
			return nil, err
		}
		mRows.Close()

		msgs, err := s.loadMessages(id)
		if err != nil {
			return nil, err
		}
		items[i].messages = msgs
	}
	return items, nil
}

func (s *sqliteStore) appendTranscript(swarmID, memberName string, entry TranscriptEntry) error {
	ts := entry.Time
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	_, err := s.db.Exec(
		`INSERT INTO swarm_transcripts (swarm_id, member, kind, title, text, driver, model, exit_code, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		swarmID, memberName, entry.Kind, entry.Title, entry.Text, entry.Driver, entry.Model, entry.ExitCode, ts.UTC().UnixMilli(),
	)
	return err
}

func (s *sqliteStore) readTranscript(swarmID, memberName string, limit int) ([]TranscriptEntry, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if limit > 0 {
		rows, err = s.db.Query(
			`SELECT kind, title, text, driver, model, exit_code, created_at
			 FROM swarm_transcripts WHERE swarm_id = ? AND member = ? ORDER BY id DESC LIMIT ?`,
			swarmID, memberName, limit,
		)
	} else {
		rows, err = s.db.Query(
			`SELECT kind, title, text, driver, model, exit_code, created_at
			 FROM swarm_transcripts WHERE swarm_id = ? AND member = ? ORDER BY id ASC`,
			swarmID, memberName,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []TranscriptEntry
	for rows.Next() {
		var (
			e         TranscriptEntry
			createdMs int64
		)
		if err := rows.Scan(&e.Kind, &e.Title, &e.Text, &e.Driver, &e.Model, &e.ExitCode, &createdMs); err != nil {
			return nil, err
		}
		e.Time = time.UnixMilli(createdMs).UTC()
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if limit > 0 {
		slices.Reverse(out)
	}
	return out, nil
}

func (s *sqliteStore) deleteSwarm(swarmID string) error {
	_, err := s.db.Exec(`DELETE FROM swarms WHERE id = ?`, swarmID)
	return err
}
