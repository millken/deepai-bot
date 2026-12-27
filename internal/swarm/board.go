package swarm

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	StatusWaiting = "waiting"
	StatusWorking = "working"
	StatusError   = "error"
	StatusStopped = "stopped"
	StatusKilled  = "killed"

	SwarmActive    = "active"
	SwarmCompleted = "completed"

	WakeMentions = "mentions"
	WakeAny      = "any"
)

// ChannelControl records a channel lifecycle mutation on the append-only board.
type ChannelControl struct {
	Op      string   `json:"op"` // create | subscribe | unsubscribe | archive
	Channel string   `json:"channel"`
	Topic   string   `json:"topic,omitempty"`
	Members []string `json:"members,omitempty"`
}

// ChannelInfo describes one swarm channel.
type ChannelInfo struct {
	Name      string    `json:"name"`
	Topic     string    `json:"topic,omitempty"`
	CreatedBy string    `json:"created_by,omitempty"`
	Archived  bool      `json:"archived,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// BoardMessage is one append-only entry in board.jsonl.
type BoardMessage struct {
	Seq      int64           `json:"seq"`
	Agent    string          `json:"agent"`
	Channel  string          `json:"channel,omitempty"`
	Text     string          `json:"text"`
	Time     time.Time       `json:"time"`
	Mentions []string        `json:"mentions,omitempty"`
	All      bool            `json:"all,omitempty"`
	Channels []string        `json:"channels,omitempty"`
	Control  *ChannelControl `json:"control,omitempty"`
}

// MemberState tracks one swarm participant (coordinator, native worker, or CLI worker).
type MemberState struct {
	Name              string    `json:"name"`
	Role              string    `json:"role"`   // coordinator | worker | reviewer | narrator
	Driver            string    `json:"driver"` // deepai | claude | agy | codex | opencode | cursor
	Model             string    `json:"model,omitempty"`
	Permission        string    `json:"permission,omitempty"`     // readonly | edit | full
	WorkspaceMode     string    `json:"workspace_mode,omitempty"` // inherit | share | branch
	WorkDir           string    `json:"work_dir,omitempty"`
	WriteRoot         string    `json:"write_root,omitempty"`
	Branch            string    `json:"branch,omitempty"`
	BaseCommit        string    `json:"base_commit,omitempty"`
	SessionID         string    `json:"session_id,omitempty"`
	ExternalSessionID string    `json:"external_session_id,omitempty"`
	MemberToken       string    `json:"member_token,omitempty"`
	AddedBy           string    `json:"added_by,omitempty"`
	Channels          []string  `json:"channels,omitempty"`
	WakeMode          string    `json:"wake_mode,omitempty"` // mentions | any
	ParkedSinceSeq    int64     `json:"parked_since_seq,omitempty"`
	LastReadSeq       int64     `json:"last_read_seq,omitempty"`
	LastPostSeq       int64     `json:"last_post_seq,omitempty"`
	LastPostTime      time.Time `json:"last_post_time,omitempty"`
	Posts             int       `json:"posts,omitempty"`
	Steps             int       `json:"steps,omitempty"`
	Status            string    `json:"status"` // waiting | working | error | stopped | killed
	Activity          string    `json:"activity,omitempty"`
	TurnStartedAt     time.Time `json:"turn_started_at,omitempty"`
	LastError         string    `json:"last_error,omitempty"`
	ErrorKind         string    `json:"error_kind,omitempty"` // auth | quota | timeout | error
	Killed            bool      `json:"killed,omitempty"`
	BriefSent         bool      `json:"brief_sent,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// PublicMember strips internal auth tokens before returning to API/UI clients.
func (m *MemberState) PublicCopy(headSeq int64) MemberView {
	unread := max(headSeq-m.LastReadSeq, 0)
	return MemberView{
		Name:              m.Name,
		Role:              m.Role,
		Driver:            m.Driver,
		Model:             m.Model,
		Permission:        m.Permission,
		WorkspaceMode:     m.WorkspaceMode,
		WorkDir:           m.WorkDir,
		Branch:            m.Branch,
		SessionID:         m.SessionID,
		ExternalSessionID: m.ExternalSessionID,
		AddedBy:           m.AddedBy,
		Channels:          EffectiveChannels(m.Role, m.Channels),
		WakeMode:          m.WakeMode,
		ParkedSinceSeq:    m.ParkedSinceSeq,
		LastReadSeq:       m.LastReadSeq,
		LastPostSeq:       m.LastPostSeq,
		LastPostTime:      m.LastPostTime,
		Unread:            unread,
		Posts:             m.Posts,
		Steps:             m.Steps,
		Status:            m.Status,
		Activity:          m.Activity,
		TurnStartedAt:     m.TurnStartedAt,
		LastError:         m.LastError,
		ErrorKind:         m.ErrorKind,
		Killed:            m.Killed,
		UpdatedAt:         m.UpdatedAt,
	}
}

// MemberView is the safe JSON projection of MemberState.
type MemberView struct {
	Name              string    `json:"name"`
	Role              string    `json:"role"`
	Driver            string    `json:"driver"`
	Model             string    `json:"model,omitempty"`
	Permission        string    `json:"permission,omitempty"`
	WorkspaceMode     string    `json:"workspace_mode,omitempty"`
	WorkDir           string    `json:"work_dir,omitempty"`
	Branch            string    `json:"branch,omitempty"`
	SessionID         string    `json:"session_id,omitempty"`
	ExternalSessionID string    `json:"external_session_id,omitempty"`
	AddedBy           string    `json:"added_by,omitempty"`
	Channels          []string  `json:"channels,omitempty"`
	WakeMode          string    `json:"wake_mode,omitempty"`
	ParkedSinceSeq    int64     `json:"parked_since_seq,omitempty"`
	LastReadSeq       int64     `json:"last_read_seq,omitempty"`
	LastPostSeq       int64     `json:"last_post_seq,omitempty"`
	LastPostTime      time.Time `json:"last_post_time,omitempty"`
	Unread            int64     `json:"unread"`
	Posts             int       `json:"posts"`
	Steps             int       `json:"steps"`
	Status            string    `json:"status"`
	Activity          string    `json:"activity,omitempty"`
	TurnStartedAt     time.Time `json:"turn_started_at,omitempty"`
	LastError         string    `json:"last_error,omitempty"`
	ErrorKind         string    `json:"error_kind,omitempty"`
	Killed            bool      `json:"killed,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// PlanGoal summarizes the swarm objective for the Overview tab.
type PlanGoal struct {
	Title string `json:"title"`
	Line  string `json:"line,omitempty"`
}

// PlanThread groups related workers under an outcome-oriented workstream.
type PlanThread struct {
	ID    string   `json:"id"`
	Title string   `json:"title"`
	Goal  string   `json:"goal,omitempty"`
	Tasks []string `json:"tasks,omitempty"`
}

// Plan is persisted as plan.json.
type Plan struct {
	Goal    PlanGoal          `json:"goal"`
	Tasks   map[string]string `json:"tasks,omitempty"`
	Threads []PlanThread      `json:"threads,omitempty"`
}

// RoleModelConfig specifies default driver/model/workspace/permission for a swarm role.
type RoleModelConfig struct {
	Driver     string `json:"driver,omitempty"`     // deepai | claude | agy | codex | opencode | cursor
	Model      string `json:"model,omitempty"`      // native model alias or CLI submodel
	Workspace  string `json:"workspace,omitempty"`  // inherit | share | branch
	Permission string `json:"permission,omitempty"` // readonly | edit | full
}

// SwarmConfig holds persistent role-routing defaults (global or per-swarm override).
type SwarmConfig struct {
	CoordinatorModel string          `json:"coordinator_model,omitempty"`
	Coding           RoleModelConfig `json:"coding,omitempty"`
	Review           RoleModelConfig `json:"review,omitempty"`
}

// SwarmState is persisted as members.json.
type SwarmState struct {
	ID                      string                  `json:"id"`
	Title                   string                  `json:"title"`
	CoordinatorSessionID    string                  `json:"coordinator_session_id"`
	BotID                   string                  `json:"bot_id"`
	WorkDir                 string                  `json:"work_dir"`
	Status                  string                  `json:"status"`
	HeadSeq                 int64                   `json:"head_seq"`
	DisableFindings         bool                    `json:"disable_findings,omitempty"`
	LastReviewerObservedSeq int64                   `json:"last_reviewer_observed_seq,omitempty"`
	Config                  *SwarmConfig            `json:"config,omitempty"`
	Channels                map[string]*ChannelInfo `json:"channels,omitempty"`
	Members                 map[string]*MemberState `json:"members"`
	CreatedAt               time.Time               `json:"created_at"`
	UpdatedAt               time.Time               `json:"updated_at"`
}

// MentionEdge aggregates directed communication between members for Graph view.
type MentionEdge struct {
	From   string `json:"from"`
	To     string `json:"to"`
	Count  int    `json:"count"`
	Direct int    `json:"direct"`
	ViaAll int    `json:"via_all"`
}

// Alert surfaces deterministic errors, quota limits, and stall warnings.
type Alert struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"` // error | quota | stall | worktree
	Member    string    `json:"member,omitempty"`
	Text      string    `json:"text"`
	Detail    string    `json:"detail,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// SwarmSummary is returned by GET /v1/swarms.
type SwarmSummary struct {
	ID                   string    `json:"id"`
	Title                string    `json:"title"`
	CoordinatorSessionID string    `json:"coordinator_session_id"`
	BotID                string    `json:"bot_id"`
	WorkDir              string    `json:"work_dir"`
	Status               string    `json:"status"`
	HeadSeq              int64     `json:"head_seq"`
	Working              int       `json:"working"`
	Waiting              int       `json:"waiting"`
	Errors               int       `json:"errors"`
	Killed               int       `json:"killed"`
	TotalMembers         int       `json:"total_members"`
	UpdatedAt            time.Time `json:"updated_at"`
	CreatedAt            time.Time `json:"created_at"`
}

// SwarmSnapshot is returned by GET /v1/swarms/{id}.
type SwarmSnapshot struct {
	ID                   string                  `json:"id"`
	Title                string                  `json:"title"`
	CoordinatorSessionID string                  `json:"coordinator_session_id"`
	BotID                string                  `json:"bot_id"`
	WorkDir              string                  `json:"work_dir"`
	Status               string                  `json:"status"`
	HeadSeq              int64                   `json:"head_seq"`
	DisableFindings      bool                    `json:"disable_findings,omitempty"`
	Config               *SwarmConfig            `json:"config,omitempty"`
	Plan                 *Plan                   `json:"plan,omitempty"`
	Channels             map[string]*ChannelInfo `json:"channels,omitempty"`
	Members              []MemberView            `json:"members"`
	Messages             []BoardMessage          `json:"messages"`
	MessagesOffset       int                     `json:"messages_offset,omitempty"`
	Edges                []MentionEdge           `json:"edges"`
	Alerts               []Alert                 `json:"alerts,omitempty"`
	CreatedAt            time.Time               `json:"created_at"`
	UpdatedAt            time.Time               `json:"updated_at"`
}

// TranscriptEntry records one turn/event in a member's log file.
type TranscriptEntry struct {
	Time     time.Time `json:"time"`
	Kind     string    `json:"kind"` // prompt | assistant | tool | error | system
	Title    string    `json:"title,omitempty"`
	Text     string    `json:"text"`
	Driver   string    `json:"driver,omitempty"`
	Model    string    `json:"model,omitempty"`
	ExitCode int       `json:"exit_code,omitempty"`
}

func writeFileAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.%d.%d.tmp", path, os.Getpid(), time.Now().UnixNano())
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func writeJSONFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data)
}

func readJSONFile[T any](path string) (T, bool, error) {
	var zero T
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return zero, false, nil
		}
		return zero, false, err
	}
	if err := json.Unmarshal(data, &zero); err != nil {
		return zero, false, err
	}
	return zero, true, nil
}

func appendJSONLine(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

func readBoardMessages(path string) ([]BoardMessage, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []BoardMessage
	r := bufio.NewReaderSize(f, 64*1024)
	for {
		raw, rerr := r.ReadBytes('\n')
		if len(raw) > 0 {
			line := strings.TrimSpace(string(raw))
			if line != "" {
				var m BoardMessage
				if json.Unmarshal([]byte(line), &m) == nil {
					out = append(out, m)
				}
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return out, nil
			}
			return out, rerr
		}
	}
}

func readTranscript(path string, limit int) ([]TranscriptEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []TranscriptEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e TranscriptEntry
		if json.Unmarshal([]byte(line), &e) == nil {
			out = append(out, e)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, sc.Err()
}

func computeEdges(msgs []BoardMessage, members map[string]*MemberState) []MentionEdge {
	type key struct{ from, to string }
	agg := map[key]*MentionEdge{}
	names := slices.Sorted(maps.Keys(members))
	add := func(from, to string, viaAll bool) {
		if from == "" || to == "" || from == to || from == "user" || from == "system" {
			return
		}
		k := key{from: from, to: to}
		e := agg[k]
		if e == nil {
			e = &MentionEdge{From: from, To: to}
			agg[k] = e
		}
		e.Count++
		if viaAll {
			e.ViaAll++
		} else {
			e.Direct++
		}
	}
	for _, m := range msgs {
		if m.Control != nil {
			continue
		}
		for _, to := range m.Mentions {
			add(m.Agent, to, false)
		}
		if m.All {
			for _, n := range names {
				if !slices.Contains(m.Mentions, n) {
					add(m.Agent, n, true)
				}
			}
		}
	}
	out := make([]MentionEdge, 0, len(agg))
	for _, e := range agg {
		out = append(out, *e)
	}
	slices.SortFunc(out, func(a, b MentionEdge) int {
		if a.From != b.From {
			return strings.Compare(a.From, b.From)
		}
		return strings.Compare(a.To, b.To)
	})
	return out
}
