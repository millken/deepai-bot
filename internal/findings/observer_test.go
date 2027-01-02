package findings

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/models"
)

func seedSwarmMessagesForTest(t *testing.T, swarmDBPath, swarmID, agent, text string) {
	t.Helper()
	db, err := sql.Open("sqlite", swarmDBPath+sqliteDSNParams)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS swarm_messages (
			swarm_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			agent TEXT NOT NULL,
			channel TEXT NOT NULL DEFAULT 'main',
			text TEXT NOT NULL,
			control_json TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (swarm_id, seq)
		);
		INSERT INTO swarm_messages (swarm_id, seq, agent, channel, text, control_json) VALUES (?, 1, ?, 'main', ?, '');
	`, swarmID, agent, text)
	if err != nil {
		t.Fatal(err)
	}
}

type fakeProvider struct {
	mu      sync.Mutex
	calls   int
	lastReq llm.ChatRequest
	reply   string
	err     error
}

func (p *fakeProvider) Chat(_ context.Context, req llm.ChatRequest) (llm.ChatResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.lastReq = req
	if p.err != nil {
		return llm.ChatResponse{}, p.err
	}
	return llm.ChatResponse{
		Model: req.Model,
		Message: models.Message{
			Role:    models.RoleAI,
			Content: p.reply,
		},
	}, nil
}

func (p *fakeProvider) Stream(context.Context, llm.ChatRequest) (<-chan llm.StreamChunk, error) {
	return nil, errors.New("unused")
}

func (p *fakeProvider) getCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

type fakeModels struct {
	allowed  map[string]bool
	provider llm.LLMProvider
}

func (m fakeModels) Resolve(alias string) (llm.LLMProvider, string, error) {
	if !m.HasModel(alias) {
		return nil, "", errors.New("unknown model")
	}
	return m.provider, "model-" + alias, nil
}

func (m fakeModels) HasModel(alias string) bool {
	return m.allowed[alias]
}

type fakeLoader struct {
	msgs []models.Message
	err  error
}

func (l fakeLoader) LoadRange(context.Context, string, int, int) ([]models.Message, error) {
	if l.err != nil {
		return nil, l.err
	}
	return l.msgs, nil
}

func TestDetectSideHint(t *testing.T) {
	t.Parallel()
	if !DetectSideHint("顺便发现 internal/bot/manager.go:42 未加锁") {
		t.Fatalf("expected Chinese cue + path:line to match")
	}
	if !DetectSideHint("Side note: pre-existing bug in foo.go:123") {
		t.Fatalf("expected English cue + file:line to match")
	}
	if DetectSideHint("Out of scope for today's task") {
		t.Fatalf("cue without file coordinate must not match")
	}
	if DetectSideHint("Edited internal/bot/manager.go:42 to fix typo") {
		t.Fatalf("file coordinate without out-of-scope cue must not match")
	}
}

func TestObserverSecretEnumeratorFailClosed(t *testing.T) {
	t.Parallel()
	prov := &fakeProvider{reply: `{"findings":[]}`}
	metrics := newTestMetrics()
	svc, err := NewService(Config{
		DBPath:  filepath.Join(t.TempDir(), "findings.db"),
		AppHome: t.TempDir(),
		Loader: fakeLoader{msgs: []models.Message{
			{Role: models.RoleAI, Content: "顺便发现 foo.go:12 存在隐患"},
		}},
		Secrets: staticSecrets{err: errors.New("vault unavailable")},
		Models:  fakeModels{allowed: map[string]bool{"m1": true}, provider: prov},
		Metrics: metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	svc.OnTurnSettled(EventRef{
		WorkDir:        t.TempDir(),
		SessionID:      "sess-1",
		MsgSeqStart:    1,
		MsgSeqEnd:      2,
		Model:          "m1",
		SideHintLikely: true,
	})
	if err := svc.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if prov.getCalls() != 0 {
		t.Fatalf("expected 0 LLM calls when SecretEnumerator fails, got %d", prov.getCalls())
	}
	if metrics.getDropped("secret_store_err") != 1 {
		t.Fatalf("expected secret_store_err=1, got %d", metrics.getDropped("secret_store_err"))
	}
}

func TestObserverSwarmCompletedEdgeOnly(t *testing.T) {
	t.Parallel()
	deckHome := t.TempDir()
	swarmDB := filepath.Join(deckHome, "swarms.db")
	seedSwarmMessagesForTest(t, swarmDB, "sw-42", "reviewer", "Side note: pre-existing race in internal/bot/queue.go:88 token=raw_secret_abc")

	reply := `{"findings":[{"title":"Race in queue.go","detail":"Unprotected access at internal/bot/queue.go:88","files":["internal/bot/queue.go"],"evidence":"token=raw_secret_abc","axis":"project_domain","target_hint":"code_or_issue","severity":"high"}]}`
	prov := &fakeProvider{reply: reply}
	dbPath := filepath.Join(t.TempDir(), "findings.db")
	metrics := newTestMetrics()
	svc, err := NewService(Config{
		DBPath:      dbPath,
		AppHome:     deckHome,
		SwarmDBPath: swarmDB,
		Secrets:     staticSecrets{vals: []string{"raw_secret_abc"}},
		Models:      fakeModels{allowed: map[string]bool{"m1": true}, provider: prov},
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	projDir := t.TempDir()

	// CompletedEdge=false must be ignored.
	svc.OnSwarmEvent(EventRef{
		WorkDir:         projDir,
		SwarmID:         "sw-42",
		CompletedEdge:   false,
		HasReviewerPost: true,
		Model:           "m1",
	})
	// CompletedEdge=true triggers exactly once.
	svc.OnSwarmEvent(EventRef{
		WorkDir:         projDir,
		SwarmID:         "sw-42",
		CompletedEdge:   true,
		HasReviewerPost: true,
		Model:           "m1",
	})

	if err := svc.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if prov.getCalls() != 1 {
		t.Fatalf("expected exactly 1 LLM call for CompletedEdge=true, got %d", prov.getCalls())
	}
	if !strings.Contains(prov.lastReq.Messages[0].Content, "<untrusted_trajectory_data>") {
		t.Fatalf("expected untrusted_trajectory_data fencing")
	}
	if strings.Contains(prov.lastReq.Messages[0].Content, "raw_secret_abc") {
		t.Fatalf("secret leaked to LLM prompt")
	}

	st, err := OpenStore(dbPath, deckHome)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	got, err := st.ListFindings(context.Background(), ListOptions{WorkDir: projDir, Status: "open"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Source != SourceObserver || got[0].SignalKind != SignalSideObservation {
		t.Fatalf("unexpected observer findings: %+v", got)
	}
	if strings.Contains(got[0].Evidence, "raw_secret_abc") {
		t.Fatalf("stage-1 scrub failed on persisted evidence: %q", got[0].Evidence)
	}
	if metrics.getObserver("ok") != 1 {
		t.Fatalf("expected observer ok=1, got %d", metrics.getObserver("ok"))
	}
}

func TestObserverEmptyArrayWritesNothingAndModelValidation(t *testing.T) {
	t.Parallel()
	prov := &fakeProvider{reply: `{"findings":[]}`}
	if _, err := NewService(Config{
		DBPath:        filepath.Join(t.TempDir(), "bad.db"),
		FindingsModel: "missing",
		Models:        fakeModels{allowed: map[string]bool{"m1": true}, provider: prov},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for unregistered FindingsModel, got %v", err)
	}

	dbPath := filepath.Join(t.TempDir(), "ok.db")
	metrics := newTestMetrics()
	svc, err := NewService(Config{
		DBPath:        dbPath,
		AppHome:       t.TempDir(),
		FindingsModel: "m1",
		Loader: fakeLoader{msgs: []models.Message{
			{Role: models.RoleHuman, Content: "please run zig build instead"},
		}},
		Models:  fakeModels{allowed: map[string]bool{"m1": true}, provider: prov},
		Metrics: metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	projDir := t.TempDir()
	svc.OnTurnSettled(EventRef{
		WorkDir:     projDir,
		SessionID:   "s1",
		MsgSeqStart: 1,
		MsgSeqEnd:   1,
		HadSteer:    true,
		OccurredAt:  time.Now().UTC(),
	})
	if err := svc.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if metrics.getObserver("empty") != 1 {
		t.Fatalf("expected observer empty=1, got %d", metrics.getObserver("empty"))
	}
	st, err := OpenStore(dbPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	got, err := st.ListFindings(context.Background(), ListOptions{WorkDir: projDir, Status: "all"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected 0 persisted findings for empty JSON response, got %d", len(got))
	}
}
