package findings

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type testMetrics struct {
	mu       sync.Mutex
	recorded map[string]int
	dropped  map[string]int
	observer map[string]int
	actions  map[string]int
}

func newTestMetrics() *testMetrics {
	return &testMetrics{
		recorded: map[string]int{},
		dropped:  map[string]int{},
		observer: map[string]int{},
		actions:  map[string]int{},
	}
}

func (m *testMetrics) RecordFinding(source, axis string) {
	m.mu.Lock()
	m.recorded[source+":"+axis]++
	m.mu.Unlock()
}

func (m *testMetrics) RecordDropped(reason string) {
	m.mu.Lock()
	m.dropped[reason]++
	m.mu.Unlock()
}

func (m *testMetrics) RecordObserverRun(status string) {
	m.mu.Lock()
	m.observer[status]++
	m.mu.Unlock()
}

func (m *testMetrics) RecordAction(action string) {
	m.mu.Lock()
	m.actions[action]++
	m.mu.Unlock()
}

func (m *testMetrics) getDropped(reason string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dropped[reason]
}

func (m *testMetrics) getObserver(status string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.observer[status]
}

func (m *testMetrics) getAction(action string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.actions[action]
}

func TestHardSignalsStrictRules(t *testing.T) {
	t.Parallel()
	projDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "findings.db")
	svc, err := NewService(Config{DBPath: dbPath, AppHome: t.TempDir(), DisableObserver: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}

	// Single and double transient failures (or recovered pair) must produce 0 findings.
	svc.OnTurnSettled(EventRef{
		WorkDir:    projDir,
		TurnStatus: "completed",
		Metrics: []ToolMetricSummary{
			{ToolName: "bash", Status: "failed", TargetKey: "h1"},
		},
	})
	svc.OnTurnSettled(EventRef{
		WorkDir:    projDir,
		TurnStatus: "completed",
		Metrics: []ToolMetricSummary{
			{ToolName: "edit_file", Status: "failed", TargetKey: "a.go"},
			{ToolName: "edit_file", Status: "failed", TargetKey: "a.go"},
			{ToolName: "edit_file", Status: "completed", TargetKey: "a.go"},
		},
	})
	// Client/shutdown cancels and swarm quota alerts must produce 0 findings.
	svc.OnTurnSettled(EventRef{
		WorkDir:      projDir,
		TurnStatus:   "timed_out",
		CancelSource: "client",
	})
	svc.OnSwarmEvent(EventRef{
		WorkDir:   projDir,
		SwarmID:   "sw-1",
		ErrorKind: "quota",
	})
	// DisableFindings must short-circuit even severe failures.
	svc.OnTurnSettled(EventRef{
		WorkDir:         projDir,
		TurnStatus:      "failed",
		DisableFindings: true,
	})

	// 3 consecutive bash failures => exactly 1 repeated_tool_failure finding (project_domain).
	svc.OnTurnSettled(EventRef{
		WorkDir:    projDir,
		TurnStatus: "completed",
		Metrics: []ToolMetricSummary{
			{ToolName: "bash", Status: "failed", TargetKey: "hash_cmd"},
			{ToolName: "bash", Status: "failed", TargetKey: "hash_cmd"},
			{ToolName: "bash", Status: "failed", TargetKey: "hash_cmd"},
		},
	})
	// run_code degradation followed by 3 serial bash/read_file calls => 1 runcode_degradation.
	svc.OnTurnSettled(EventRef{
		WorkDir:    projDir,
		TurnStatus: "completed",
		Metrics: []ToolMetricSummary{
			{ToolName: "run_code", Status: "failed", Outcome: "timeout", TargetKey: "rc_hash"},
			{ToolName: "read_file", Status: "completed", TargetKey: "x.go"},
			{ToolName: "read_file", Status: "completed", TargetKey: "y.go"},
			{ToolName: "bash", Status: "completed", TargetKey: "z"},
		},
	})
	// Unrecovered 2 failures on same (tool, target_key) separated by another tool.
	svc.OnTurnSettled(EventRef{
		WorkDir:    projDir,
		TurnStatus: "completed",
		Metrics: []ToolMetricSummary{
			{ToolName: "edit_file", Status: "failed", TargetKey: "pkg/foo.go"},
			{ToolName: "read_file", Status: "completed", TargetKey: "pkg/bar.go"},
			{ToolName: "edit_file", Status: "failed", TargetKey: "pkg/foo.go"},
		},
	})
	// Workflow and schedule Phase 2 rules.
	svc.OnWorkflowFinished(EventRef{WorkDir: projDir, RunID: "wf-1", WorkflowOutcome: "stalled"})
	svc.OnWorkflowFinished(EventRef{WorkDir: projDir, RunID: "wf-2", WorkflowOutcome: "cancelled"})
	svc.OnScheduleFinished(EventRef{WorkDir: projDir, RunID: "sc-1", ScheduleStatus: "ok", AutoAnswers: 2})

	if err := svc.Close(context.Background()); err != nil {
		t.Fatal(err)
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
	if len(got) != 5 {
		t.Fatalf("expected 5 findings, got %d: %+v", len(got), got)
	}
	kinds := map[string]int{}
	for _, f := range got {
		kinds[f.SignalKind]++
	}
	if kinds[SignalRepeatedToolFailure] != 2 || kinds[SignalRunCodeDegradation] != 1 ||
		kinds[SignalWorkflowRunFailed] != 1 || kinds[SignalScheduleRunDegraded] != 1 {
		t.Fatalf("unexpected signal counts: %+v", kinds)
	}
}

func TestScrubFullTextAcross16KiBCropBoundary(t *testing.T) {
	t.Parallel()
	secret := "MY_ULTRA_SECRET_TOKEN_1234567890"
	prefix := strings.Repeat("a", MaxObserverInputBytes-10)
	raw := prefix + secret + " trailing" +
		"\u200b\u202e\U000e0041" +
		" Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig" +
		" sk-proj-abcdefghij123456" +
		" ghp_1234567890abcdef" +
		" enc:v1:abc123:def456" +
		" password=supersecretvalue" +
		" https://alice:hunter2@example.com/repo"

	scrubbed := ScrubFullText(raw, []string{secret})
	for _, forbidden := range []string{
		secret,
		"MY_ULTRA",
		"eyJhbGciOiJIUzI1NiJ9",
		"sk-proj-abcdefghij123456",
		"ghp_1234567890abcdef",
		"enc:v1:abc123:def456",
		"supersecretvalue",
		"alice:hunter2",
		"\u200b",
		"\u202e",
		"\U000e0041",
	} {
		if strings.Contains(scrubbed, forbidden) {
			t.Fatalf("scrubbed output leaked %q", forbidden)
		}
	}

	cropped := CropSanitizedText(scrubbed, MaxObserverInputBytes)
	if !utf8.ValidString(cropped) {
		t.Fatalf("cropped output is invalid UTF-8")
	}
	if len(cropped) > MaxObserverInputBytes {
		t.Fatalf("cropped output exceeded limit: %d", len(cropped))
	}
	if strings.Contains(cropped, "MY_ULTRA") || strings.Contains(cropped, "[REDACTED") && !strings.Contains(cropped, "[REDACTED:") {
		t.Fatalf("cropped output leaked fragment or split marker")
	}
	if len(cropped) != MaxObserverInputBytes-10 {
		t.Fatalf("expected crop to back up before split REDACTED marker to %d, got %d", MaxObserverInputBytes-10, len(cropped))
	}

	// Ensure multi-byte UTF-8 runes are never split.
	cjk := strings.Repeat("中", 20)
	cjkCrop := CropSanitizedText(cjk, 10)
	if !utf8.ValidString(cjkCrop) || len(cjkCrop) != 9 {
		t.Fatalf("expected 9-byte valid UTF-8 crop, got len=%d valid=%v", len(cjkCrop), utf8.ValidString(cjkCrop))
	}
}

func TestSlowWriterNonBlockingAndDropOnFull(t *testing.T) {
	t.Parallel()
	metrics := newTestMetrics()
	svc, err := NewService(Config{
		DBPath:          filepath.Join(t.TempDir(), "findings.db"),
		AppHome:         t.TempDir(),
		Metrics:         metrics,
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}

	// Hold an exclusive write transaction to stall SQLite writes inside the ingest worker.
	tx, err := svc.store.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	projDir := t.TempDir()
	if _, err := upsertProjectTx(context.Background(), tx, canonicalPath(projDir), "abc", time.Now().UTC().UnixMilli()); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}

	start := time.Now()
	for range eventQueueCap + 40 {
		svc.OnTurnSettled(EventRef{
			WorkDir:    projDir,
			TurnStatus: "failed",
		})
	}
	elapsed := time.Since(start)
	if elapsed > 200*time.Millisecond {
		_ = tx.Rollback()
		t.Fatalf("OnTurnSettled blocked for %v under slow SQLite writer", elapsed)
	}
	_ = tx.Rollback()

	if metrics.getDropped("event_queue_full") == 0 {
		t.Fatalf("expected event_queue_full drops when overflowing eventCh")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestAddManualNoteValidationAndScrubbing(t *testing.T) {
	t.Parallel()
	svc, err := NewService(Config{
		DBPath:          filepath.Join(t.TempDir(), "findings.db"),
		AppHome:         t.TempDir(),
		Secrets:         staticSecrets{vals: []string{"manual-secret-xyz"}},
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	projDir := t.TempDir()
	// > 8 KiB must return ErrInvalidInput.
	_, err = svc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		Note:    strings.Repeat("x", MaxManualNoteBytes+1),
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for >8KiB manual note, got %v", err)
	}

	f, err := svc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		BotID:   "default",
		Note:    "Check leak of manual-secret-xyz in handler",
	})
	if err != nil {
		t.Fatal(err)
	}
	if f.Source != SourceManual || f.SignalKind != SignalManualNote {
		t.Fatalf("unexpected source/signal: %s/%s", f.Source, f.SignalKind)
	}
	if strings.Contains(f.Detail, "manual-secret-xyz") || !strings.Contains(f.Detail, "[REDACTED:BOT_SECRET]") {
		t.Fatalf("manual note was not scrubbed: %q", f.Detail)
	}
}

type staticSecrets struct {
	vals []string
	err  error
}

func (s staticSecrets) ListSecretValues(context.Context, string) ([]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.vals, nil
}
