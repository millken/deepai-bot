package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
)

type blockingSwarmLauncher struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (l *blockingSwarmLauncher) LaunchFixSwarm(ctx context.Context, _ findings.Finding, _ string, _ bool) (string, string, error) {
	l.once.Do(func() { close(l.entered) })
	select {
	case <-l.release:
		return "sess_fix_1", "sw_fix_1", nil
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

type blockingTriageAnalyzer struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (a *blockingTriageAnalyzer) Analyze(ctx context.Context, in findings.TriageInput) (findings.TriageProposal, error) {
	a.once.Do(func() { close(a.entered) })
	select {
	case <-a.release:
	case <-ctx.Done():
		return findings.TriageProposal{}, ctx.Err()
	}
	return findings.TriageProposal{
		SummaryMD: "mock triage",
		Clusters: []findings.Cluster{{
			ID:        "cls_mock_1",
			ProjectID: in.Project.ID,
			Status:    findings.ClusterStatusActive,
			Title:     "Mock cluster",
			Axis:      findings.AxisProjectDomain,
		}},
		Findings: func() []findings.Finding {
			out := make([]findings.Finding, 0, len(in.Open))
			for _, f := range in.Open {
				f.ClusterID = "cls_mock_1"
				out = append(out, f)
			}
			return out
		}(),
	}, nil
}

func TestFindingsHTTPAPIAndMetricsAndWebAssets(t *testing.T) {
	ctx := t.Context()
	deckHome := t.TempDir()
	dirA := t.TempDir()
	dirB := t.TempDir()

	secrets := NewMemorySecretStore()
	const storedSecret = "sk-bot-secret-value-XYZ987"
	if _, err := secrets.SetSecret(ctx, DefaultBotID, "API_KEY", storedSecret); err != nil {
		t.Fatal(err)
	}

	m, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          NewMemoryStore(),
		Secrets:        secrets,
		WorkDir:        dirA,
		MultiWorkspace: true,
		BotDataDir:     t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(ctx)

	launcher := &blockingSwarmLauncher{entered: make(chan struct{}), release: make(chan struct{})}
	analyzer := &blockingTriageAnalyzer{entered: make(chan struct{}), release: make(chan struct{})}

	fSvc, err := findings.NewService(findings.Config{
		DBPath:          filepath.Join(deckHome, "findings.db"),
		AppHome:         deckHome,
		Loader:          NewFindingsSessionLoader(m.opts.Store),
		Secrets:         NewFindingsSecretEnumerator(secrets),
		SkillValidator:  NewFindingsSkillValidator(secrets),
		SwarmLauncher:   launcher,
		TriageAnalyzer:  analyzer,
		Metrics:         m.Metrics(),
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fSvc.Start(); err != nil {
		t.Fatal(err)
	}
	defer fSvc.Close(context.Background())
	m.SetFindingsService(fSvc)

	tokStore := NewMemoryTokenStore()
	roTok, err := tokStore.CreateToken(ctx, CreateTokenRequest{Name: "ro", Role: RoleReadOnly})
	if err != nil {
		t.Fatal(err)
	}

	const adminToken = "admin-tok"
	ts := httptest.NewServer(NewServer(ServerOptions{
		Manager: m,
		Token:   adminToken,
		Tokens:  tokStore,
	}))
	defer ts.Close()

	doReq := func(method, path, bearer string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			switch v := body.(type) {
			case []byte:
				rdr = bytes.NewReader(v)
			default:
				b, _ := json.Marshal(v)
				rdr = bytes.NewReader(b)
			}
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}

	// 1. Embedded Web UI serves findings workbench assets.
	for _, tc := range []struct {
		path string
		want string
	}{
		{"/", "findingsPane"},
		{"/findings.js", "FindingsPaneController"},
		{"/app.js", "FindingsPaneController"},
		{"/styles.css", ".findings-pane"},
	} {
		code, raw := doReq(http.MethodGet, tc.path, "", nil)
		if code != http.StatusOK || !strings.Contains(string(raw), tc.want) {
			t.Fatalf("GET %s -> %d, missing %q", tc.path, code, tc.want)
		}
	}

	// 2. Readonly token gets 403 on all mutating findings routes.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/findings", map[string]any{"work_dir": dirA, "note": "x"}},
		{http.MethodPatch, "/v1/findings/fnd_1", map[string]any{"status": "resolved"}},
		{http.MethodPost, "/v1/findings/fnd_1/actions/swarm", map[string]any{}},
		{http.MethodPost, "/v1/findings/fnd_1/actions/issue", map[string]any{"preview": true}},
		{http.MethodPost, "/v1/findings/fnd_1/actions/skill", map[string]any{"name": "ok-skill", "preview": true}},
		{http.MethodPost, "/v1/findings/triage", map[string]any{"work_dir": dirA, "dry_run": true}},
	} {
		code, raw := doReq(tc.method, tc.path, roTok.Token, tc.body)
		if code != http.StatusForbidden {
			t.Fatalf("readonly %s %s -> %d (%s), want 403", tc.method, tc.path, code, string(raw))
		}
	}

	// 3. Oversized manual add (> 8 KiB) returns 400.
	oversized, _ := json.Marshal(map[string]any{"work_dir": dirA, "note": strings.Repeat("a", findings.MaxManualNoteBytes+1)})
	if code, raw := doReq(http.MethodPost, "/v1/findings", adminToken, oversized); code != http.StatusBadRequest {
		t.Fatalf("oversized POST /v1/findings -> %d (%s), want 400", code, string(raw))
	}

	// 4. Valid manual add returns 202 Accepted and scrubs stored secret.
	code, raw := doReq(http.MethodPost, "/v1/findings", adminToken, map[string]any{
		"work_dir": dirA,
		"title":    "Fix leak",
		"note":     "leaked " + storedSecret + " in logs",
	})
	if code != http.StatusAccepted {
		t.Fatalf("POST /v1/findings dirA -> %d (%s), want 202", code, string(raw))
	}
	var fA findings.Finding
	if err := json.Unmarshal(raw, &fA); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(fA.Detail, storedSecret) {
		t.Fatalf("expected stored secret scrubbed from finding detail, got: %s", fA.Detail)
	}

	// Add second finding in dirB for cross-workspace isolation check.
	code, raw = doReq(http.MethodPost, "/v1/findings", adminToken, map[string]any{
		"work_dir":    dirB,
		"title":       "Skill note B",
		"note":        "Always run codegen before building.",
		"target_hint": findings.TargetProjectSkill,
	})
	if code != http.StatusAccepted {
		t.Fatalf("POST /v1/findings dirB -> %d (%s), want 202", code, string(raw))
	}
	var fB findings.Finding
	if err := json.Unmarshal(raw, &fB); err != nil {
		t.Fatal(err)
	}

	// 5. Cross-workspace isolation.
	code, raw = doReq(http.MethodGet, "/v1/findings?work_dir="+dirA+"&status=open", adminToken, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/findings dirA -> %d (%s)", code, string(raw))
	}
	var listA struct {
		Findings []findings.Finding `json:"findings"`
	}
	_ = json.Unmarshal(raw, &listA)
	if len(listA.Findings) != 1 || listA.Findings[0].ID != fA.ID {
		t.Fatalf("dirA findings = %+v, want only %s", listA.Findings, fA.ID)
	}

	code, raw = doReq(http.MethodGet, "/v1/findings?work_dir="+dirB+"&status=open", adminToken, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/findings dirB -> %d (%s)", code, string(raw))
	}
	var listB struct {
		Findings []findings.Finding `json:"findings"`
	}
	_ = json.Unmarshal(raw, &listB)
	if len(listB.Findings) != 1 || listB.Findings[0].ID != fB.ID {
		t.Fatalf("dirB findings = %+v, want only %s", listB.Findings, fB.ID)
	}

	// 6. Skill action rejects traversal, dynamic shell blocks, and stored secrets; enforces 409 conflict.
	for _, tc := range []struct {
		name string
		body map[string]any
		want int
	}{
		{"traversal", map[string]any{"name": "../evil", "content": "ok"}, http.StatusBadRequest},
		{"dynamic shell", map[string]any{"name": "codegen-rule", "content": "run !`id` first"}, http.StatusBadRequest},
		{"stored secret", map[string]any{"name": "codegen-rule", "content": "key=" + storedSecret}, http.StatusBadRequest},
	} {
		c, r := doReq(http.MethodPost, "/v1/findings/"+fB.ID+"/actions/skill", adminToken, tc.body)
		if c != tc.want {
			t.Fatalf("skill %s -> %d (%s), want %d", tc.name, c, string(r), tc.want)
		}
	}

	code, raw = doReq(http.MethodPost, "/v1/findings/"+fB.ID+"/actions/skill", adminToken, map[string]any{
		"name":    "codegen-rule",
		"content": "Always run codegen before tests.",
	})
	if code != http.StatusOK {
		t.Fatalf("skill create -> %d (%s), want 200", code, string(raw))
	}
	skillPath := filepath.Join(dirB, ".deepai", "skills", "codegen-rule", "SKILL.md")
	if _, err := os.Stat(skillPath); err != nil {
		t.Fatalf("expected skill written at %s: %v", skillPath, err)
	}
	// Repeat without overwrite -> 409 skill_exists.
	code, raw = doReq(http.MethodPost, "/v1/findings/"+fB.ID+"/actions/skill", adminToken, map[string]any{
		"name":    "codegen-rule",
		"content": "Updated rule.",
	})
	if code != http.StatusConflict {
		t.Fatalf("skill conflict -> %d (%s), want 409", code, string(raw))
	}
	// Overwrite succeeds for a fresh open finding targeting the same skill slug.
	code, raw = doReq(http.MethodPost, "/v1/findings", adminToken, map[string]any{
		"work_dir":    dirB,
		"title":       "Skill note B overwrite",
		"note":        "Updated codegen rule.",
		"target_hint": findings.TargetProjectSkill,
	})
	if code != http.StatusAccepted {
		t.Fatalf("POST /v1/findings dirB2 -> %d (%s), want 202", code, string(raw))
	}
	var fB2 findings.Finding
	if err := json.Unmarshal(raw, &fB2); err != nil {
		t.Fatal(err)
	}
	code, raw = doReq(http.MethodPost, "/v1/findings/"+fB2.ID+"/actions/skill", adminToken, map[string]any{
		"name":      "codegen-rule",
		"content":   "Updated rule with overwrite.",
		"overwrite": true,
	})
	if code != http.StatusOK {
		t.Fatalf("skill overwrite -> %d (%s), want 200", code, string(raw))
	}

	// 7. Concurrent action click: first claims atomically (200), second returns 409 with status=actioning.
	var wg sync.WaitGroup
	var firstCode int
	var firstBody []byte
	wg.Go(func() {
		firstCode, firstBody = doReq(http.MethodPost, "/v1/findings/"+fA.ID+"/actions/swarm", adminToken, map[string]any{})
	})
	select {
	case <-launcher.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first swarm launch to enter")
	}
	secondCode, secondBody := doReq(http.MethodPost, "/v1/findings/"+fA.ID+"/actions/swarm", adminToken, map[string]any{})
	if secondCode != http.StatusConflict || !strings.Contains(string(secondBody), `"status":"actioning"`) {
		t.Fatalf("concurrent swarm action -> %d (%s), want 409 with status=actioning", secondCode, string(secondBody))
	}
	close(launcher.release)
	wg.Wait()
	if firstCode != http.StatusOK || !strings.Contains(string(firstBody), "sw_fix_1") {
		t.Fatalf("first swarm action -> %d (%s), want 200 with sw_fix_1", firstCode, string(firstBody))
	}

	// 8. dry_run zero writes (no lease acquired), then real triage busy 409.
	code, raw = doReq(http.MethodPost, "/v1/findings", adminToken, map[string]any{
		"work_dir": dirA,
		"note":     "open finding for triage",
	})
	if code != http.StatusAccepted {
		t.Fatalf("POST /v1/findings triage seed -> %d (%s)", code, string(raw))
	}

	close(analyzer.release)
	dryCode, dryBody := doReq(http.MethodPost, "/v1/findings/triage", adminToken, map[string]any{
		"work_dir": dirA,
		"dry_run":  true,
		"force":    true,
	})
	if dryCode != http.StatusOK || !strings.Contains(string(dryBody), `"dry_run":true`) {
		t.Fatalf("dry_run triage -> %d (%s), want 200 dry_run=true", dryCode, string(dryBody))
	}
	code, raw = doReq(http.MethodGet, "/v1/findings/triage?work_dir="+dirA, adminToken, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/findings/triage -> %d (%s)", code, string(raw))
	}
	var trHist struct {
		Runs     []findings.TriageRun `json:"runs"`
		Clusters []findings.Cluster   `json:"clusters"`
	}
	_ = json.Unmarshal(raw, &trHist)
	if len(trHist.Runs) != 0 || len(trHist.Clusters) != 0 {
		t.Fatalf("expected dry_run zero writes, got runs=%d clusters=%d", len(trHist.Runs), len(trHist.Clusters))
	}

	// Real triage holds lease and blocks concurrent real triage with 409 triage_busy.
	analyzer.entered = make(chan struct{})
	analyzer.release = make(chan struct{})
	analyzer.once = sync.Once{}
	var triageWG sync.WaitGroup
	var firstTriageCode int
	var firstTriageBody []byte
	triageWG.Go(func() {
		firstTriageCode, firstTriageBody = doReq(http.MethodPost, "/v1/findings/triage", adminToken, map[string]any{
			"work_dir": dirA,
			"dry_run":  false,
			"force":    true,
		})
	})
	select {
	case <-analyzer.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for triage analyzer to enter")
	}
	busyCode, busyBody := doReq(http.MethodPost, "/v1/findings/triage", adminToken, map[string]any{
		"work_dir": dirA,
		"dry_run":  false,
		"force":    true,
	})
	if busyCode != http.StatusConflict || !strings.Contains(string(busyBody), "triage_busy") {
		t.Fatalf("concurrent triage -> %d (%s), want 409 triage_busy", busyCode, string(busyBody))
	}
	close(analyzer.release)
	triageWG.Wait()
	if firstTriageCode != http.StatusOK {
		t.Fatalf("first real triage -> %d (%s), want 200", firstTriageCode, string(firstTriageBody))
	}

	// 9. Record dropped/observer counters and verify /metrics exposes all 4 findings metric families.
	m.Metrics().RecordDropped("event_queue_full")
	m.Metrics().RecordObserverRun("empty")
	code, metricsRaw := doReq(http.MethodGet, "/metrics", adminToken, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /metrics -> %d", code)
	}
	metricsText := string(metricsRaw)
	for _, want := range []string{
		`deepai_findings_action_total{action="swarm"} 1`,
		`deepai_findings_action_total{action="skill"} 2`,
		`deepai_findings_recorded_total{source="manual",axis="project_domain"} 4`,
		`deepai_findings_dropped_total{reason="event_queue_full"} 1`,
		`deepai_findings_observer_runs_total{status="empty"} 1`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, metricsText)
		}
	}
}
