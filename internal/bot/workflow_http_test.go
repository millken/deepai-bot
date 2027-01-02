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
	"github.com/millken/deepai-deck/internal/schedule"
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/hook"
	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/workflow"
)

const testArtifactWFSource = `/* deepai-workflow
name: sample-report
description: Generates a markdown report artifact
args:
  target:
    type: string
    default: world
*/
workflow(async () => {
  phase("generate");
  log("hello " + args.target);
  const content = "# Report for " + args.target + "\n\nAll good.\n";
  const path = await artifact.markdown("report", content, {
    title: "Sample Report",
    primary: true,
  });
  await artifact.json("meta", { target: args.target, ok: true });
  return { path, target: args.target };
});
`

const testSlowWFSource = `/* deepai-workflow
name: slow-wf
description: Sleeps via world.run until cancelled
*/
workflow(async () => {
  phase("wait");
  await world.run("sh", ["-c", "sleep 30"], { timeoutMs: 35000 });
  return { done: true };
});
`

func newTestWorkflowEnv(t *testing.T, workDir string, h hook.Emitter) (*Manager, *wfsvc.Manager, *Server, string) {
	t.Helper()
	m, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          NewMemoryStore(),
		WorkDir:        workDir,
		MultiWorkspace: true,
		BotDataDir:     t.TempDir(),
		Hook:           h,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = m.Close(ctx)
	})

	modelsReg := llm.NewSingleModelRegistry("openai", "test-model", "http://127.0.0.1:1")
	wfMgr, err := wfsvc.NewManager(wfsvc.Options{
		DefaultWorkDir: workDir,
		Models:         modelsReg,
		OnEvent:        WorkflowOnEvent(m),
		RecordFinding:  WorkflowRecordFinding(m),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(wfMgr.Close)
	m.SetWorkflowManager(wfMgr)

	tokStore := NewMemoryTokenStore()
	roRec, err := tokStore.CreateToken(t.Context(), CreateTokenRequest{
		Name: "readonly-test",
		Role: RoleReadOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(ServerOptions{
		Manager:      m,
		Token:        "admin-tok",
		Tokens:       tokStore,
		DisableWebUI: true,
	})
	return m, wfMgr, srv, roRec.Token
}

func doWFReq(t *testing.T, baseURL, method, path, token string, body any) *http.Response {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, baseURL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp
}

func TestWorkflowHTTPDisabledReturns404(t *testing.T) {
	m, _, _ := newTestManager(t)
	ts := httptest.NewServer(NewServer(ServerOptions{Manager: m, DisableWebUI: true}))
	defer ts.Close()
	resp := doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /v1/workflows when disabled status=%d, want 404", resp.StatusCode)
	}
}

func TestWorkflowHTTPLifecycleRBACAndEvents(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	m, wfMgr, srv, roTok := newTestWorkflowEnv(t, workDir, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sub, _, _ := m.SubscribeAll(-1)
	defer sub.Close()

	// 1. Readonly token can read, but mutating routes return 403.
	resp := doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows", roTok, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readonly GET /v1/workflows status=%d, want 200", resp.StatusCode)
	}
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPut, "/v1/workflows/script", map[string]any{"name": "x", "source_code": testArtifactWFSource}},
		{http.MethodPost, "/v1/workflows/validate", map[string]any{"source_code": testArtifactWFSource}},
		{http.MethodPost, "/v1/workflows/author", map[string]any{"goal": "demo"}},
		{http.MethodPost, "/v1/workflows/run", map[string]any{"name": "sample-report"}},
		{http.MethodPost, "/v1/workflows/runs/missing/cancel", nil},
		{http.MethodPost, "/v1/workflows/clean", map[string]any{"older_than_hours": 168}},
	} {
		r := doWFReq(t, ts.URL, tc.method, tc.path, roTok, tc.body)
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("readonly %s %s status=%d, want 403", tc.method, tc.path, r.StatusCode)
		}
	}

	// 2. SaveScript rejects traversal with 400.
	resp = doWFReq(t, ts.URL, http.MethodPut, "/v1/workflows/script", "admin-tok", map[string]any{
		"work_dir":    workDir,
		"name":        "../escape",
		"source_code": testArtifactWFSource,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal PUT status=%d, want 400", resp.StatusCode)
	}

	// 3. SaveScript valid workflow + GET script + ListWorkflows.
	resp = doWFReq(t, ts.URL, http.MethodPut, "/v1/workflows/script", "admin-tok", map[string]any{
		"work_dir":    workDir,
		"name":        "sample-report",
		"source_code": testArtifactWFSource,
	})
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("PUT /v1/workflows/script status=%d body=%s", resp.StatusCode, string(b))
	}
	resp.Body.Close()

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows?work_dir="+workDir, "admin-tok", nil)
	var listResp struct {
		Workflows []wfsvc.WorkflowDescriptor `json:"workflows"`
		WorkDir   string                     `json:"work_dir"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listResp); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(listResp.Workflows) != 1 || listResp.Workflows[0].Name != "sample-report" || listResp.WorkDir != workDir {
		t.Fatalf("GET /v1/workflows = %+v", listResp)
	}

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/script?name=sample-report&work_dir="+workDir, "admin-tok", nil)
	var detail wfsvc.ScriptDetail
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !detail.Valid || !strings.Contains(detail.SourceCode, "sample-report") {
		t.Fatalf("GET /v1/workflows/script = %+v", detail)
	}

	// 4. Validate valid & invalid source.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/validate", "admin-tok", map[string]any{
		"work_dir":    workDir,
		"name":        "sample-report",
		"source_code": testArtifactWFSource,
	})
	var valOK struct {
		Valid bool `json:"valid"`
		workflow.ValidationReport
	}
	if err := json.NewDecoder(resp.Body).Decode(&valOK); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !valOK.Valid {
		t.Fatalf("validate ok status=%d body=%+v", resp.StatusCode, valOK)
	}

	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/validate", "admin-tok", map[string]any{
		"work_dir":    workDir,
		"source_code": "syntax error (((",
	})
	var valBad struct {
		Valid  bool     `json:"valid"`
		Errors []string `json:"errors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&valBad); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || valBad.Valid || len(valBad.Errors) == 0 {
		t.Fatalf("validate bad status=%d body=%+v", resp.StatusCode, valBad)
	}

	// 5. Run workflow -> 202, wait until finished, verify events/runs/artifacts.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/run", "admin-tok", map[string]any{
		"work_dir": workDir,
		"name":     "sample-report",
		"args":     map[string]string{"target": "deepai"},
	})
	if resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("POST /v1/workflows/run status=%d body=%s", resp.StatusCode, string(b))
	}
	var started wfsvc.RunView
	if err := json.NewDecoder(resp.Body).Decode(&started); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if started.RunID == "" {
		t.Fatalf("expected non-empty run_id, got %+v", started)
	}

	finished, err := wfMgr.WaitRun(t.Context(), started.RunID)
	if err != nil {
		t.Fatalf("WaitRun: %v", err)
	}
	if finished.Outcome != workflow.OutcomeOK || finished.PrimaryArtifact == "" {
		t.Fatalf("finished = %+v", finished)
	}

	// Check live bus events.
	seen := map[EventType]bool{}
	sawWrappedEvent := false
	deadline := time.After(3 * time.Second)
	for !(seen[EventWorkflowRunStarted] && seen[EventWorkflowEvent] && seen[EventWorkflowRunFinished]) {
		select {
		case e := <-sub.C:
			seen[e.Type] = true
			if e.Type == EventWorkflowEvent {
				if mp, ok := e.Workflow.(map[string]any); ok {
					if mp["run_id"] == started.RunID && mp["event"] != nil {
						sawWrappedEvent = true
					}
				}
			}
		case <-deadline:
			t.Fatalf("missing workflow bus events: seen=%v wrapped=%v", seen, sawWrappedEvent)
		}
	}
	if !sawWrappedEvent {
		t.Fatal("expected workflow_event payload with run_id and event")
	}

	// List & get runs + events.
	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs?work_dir="+workDir+"&limit=10", "admin-tok", nil)
	var runsResp struct {
		Runs []wfsvc.RunView `json:"runs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&runsResp); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(runsResp.Runs) == 0 || runsResp.Runs[0].RunID != started.RunID {
		t.Fatalf("GET /v1/workflows/runs = %+v", runsResp)
	}

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+started.RunID+"?work_dir="+workDir, "admin-tok", nil)
	var gotRun wfsvc.RunView
	if err := json.NewDecoder(resp.Body).Decode(&gotRun); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if gotRun.Outcome != workflow.OutcomeOK {
		t.Fatalf("GET run = %+v", gotRun)
	}

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+started.RunID+"/events?work_dir="+workDir+"&since=0&limit=50", "admin-tok", nil)
	var evResp struct {
		Events []workflow.Event `json:"events"`
		Total  int              `json:"total"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&evResp); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if evResp.Total == 0 || len(evResp.Events) == 0 {
		t.Fatalf("GET events = %+v", evResp)
	}

	// Artifact fetch: 200 OK, 404 missing, 400 traversal.
	artRel := finished.PrimaryArtifact
	if filepath.IsAbs(artRel) {
		if rel, rerr := filepath.Rel(finished.OutDir, artRel); rerr == nil {
			artRel = filepath.ToSlash(rel)
		}
	}
	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+started.RunID+"/artifacts/"+artRel+"?work_dir="+workDir, "admin-tok", nil)
	artBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(artBody), "Report for deepai") {
		t.Fatalf("artifact status=%d body=%q", resp.StatusCode, string(artBody))
	}

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+started.RunID+"/artifacts/does-not-exist.md?work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing artifact status=%d, want 404", resp.StatusCode)
	}

	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+started.RunID+"/artifacts/..%2F..%2Fetc%2Fpasswd?work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal artifact status=%d, want 400", resp.StatusCode)
	}

	// 6. Clean dry_run must NOT delete the run directory.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/clean", "admin-tok", map[string]any{
		"work_dir":         workDir,
		"older_than_hours": 1,
		"dry_run":          true,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("clean dry_run status=%d, want 200", resp.StatusCode)
	}
	if _, err := os.Stat(finished.OutDir); err != nil {
		t.Fatalf("dry_run clean removed outDir %s: %v", finished.OutDir, err)
	}
}

func TestParseWorkflowCommand(t *testing.T) {
	spec, ok, err := parseWorkflowCommand(`/workflow run sample-report --dry-run --model fast --concurrency 2 --timeout 45s --workdir "/tmp/my repo" target="hello world" count=3`)
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if spec.name != "sample-report" || !spec.dryRun || spec.model != "fast" || spec.concurrency != 2 || spec.timeout != 45*time.Second || spec.workDir != "/tmp/my repo" {
		t.Fatalf("spec = %+v", spec)
	}
	if spec.args["target"] != "hello world" || spec.args["count"] != "3" {
		t.Fatalf("args = %+v", spec.args)
	}

	if _, ok, _ := parseWorkflowCommand("summarize today's PRs"); ok {
		t.Fatal("expected normal prompt not to match /workflow run")
	}
	if _, ok, err := parseWorkflowCommand("/workflow run"); !ok || err == nil {
		t.Fatalf("bare /workflow run expected ok=true err!=nil, got ok=%v err=%v", ok, err)
	}
}

type captureHook struct {
	mu     sync.Mutex
	events []hook.Event
}

func (c *captureHook) Fire(_ context.Context, e hook.Event) {
	c.mu.Lock()
	c.events = append(c.events, e)
	c.mu.Unlock()
}

func (c *captureHook) Wait() []hook.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]hook.Event(nil), c.events...)
}

func TestScheduleDirectWorkflowRunAndCancel(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	ch := &captureHook{}
	m, wfMgr, _, _ := newTestWorkflowEnv(t, workDir, ch)
	if _, err := wfMgr.SaveScript(workDir, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.SaveScript(workDir, "slow-wf", testSlowWFSource); err != nil {
		t.Fatal(err)
	}

	svc, _ := newScheduleTestService(t, m)

	sch, err := svc.Create(t.Context(), schedule.CreateInput{
		Name:     "scheduled-wf",
		Prompt:   `/workflow run sample-report target="cron job"`,
		Trigger:  schedule.Trigger{Type: schedule.TriggerOnce, In: "1h"},
		Timezone: "UTC",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := svc.RunNow(t.Context(), sch.ID, "wf-sched-1")
	if err != nil {
		t.Fatal(err)
	}
	fin := waitRunStatus(t, svc, run.ID, schedule.RunCompleted)
	if fin.SessionID != "" {
		t.Fatalf("expected direct workflow run to skip LLM session, got session_id=%q", fin.SessionID)
	}
	if !strings.Contains(fin.Output, "workflow run") || !strings.Contains(fin.Output, "ok") || !strings.Contains(fin.Output, "artifact=") {
		t.Fatalf("unexpected scheduled workflow output: %q", fin.Output)
	}

	// Verify outbound Notify hook received schedule_run_end.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		evts := ch.Wait()
		for _, e := range evts {
			if e.Kind == hook.EventScheduleRunEnd && e.RunID == run.ID {
				goto notified
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected EventScheduleRunEnd hook for run %s, got %+v", run.ID, ch.Wait())

notified:
	// Verify cancelling a running scheduled workflow cancels the underlying workflow run.
	slowSch, err := svc.Create(t.Context(), schedule.CreateInput{
		Name:     "scheduled-slow-wf",
		Prompt:   "/workflow run slow-wf",
		Trigger:  schedule.Trigger{Type: schedule.TriggerOnce, In: "1h"},
		Timezone: "UTC",
	})
	if err != nil {
		t.Fatal(err)
	}
	slowRun, err := svc.RunNow(t.Context(), slowSch.ID, "wf-sched-cancel")
	if err != nil {
		t.Fatal(err)
	}
	waitRunStatus(t, svc, slowRun.ID, schedule.RunRunning)
	if _, err := svc.CancelRun(t.Context(), slowRun.ID); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	waitRunStatus(t, svc, slowRun.ID, schedule.RunCancelled)
}

func TestWorkflowPromoteAndGlobalSaveScope(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dirA := t.TempDir()
	dirB := t.TempDir()
	_, wfMgr, srv, roTok := newTestWorkflowEnv(t, dirA, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if _, err := wfMgr.SaveScript(dirA, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}

	// Readonly token cannot promote.
	resp := doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/promote", roTok, map[string]any{
		"work_dir": dirA,
		"name":     "sample-report",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("readonly promote status=%d, want 403", resp.StatusCode)
	}

	// Promote copy -> 200 global.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/promote", "admin-tok", map[string]any{
		"work_dir": dirA,
		"name":     "sample-report",
	})
	var promoted wfsvc.ScriptDetail
	if err := json.NewDecoder(resp.Body).Decode(&promoted); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || promoted.Source != "global" {
		t.Fatalf("promote status=%d detail=%+v", resp.StatusCode, promoted)
	}

	// Duplicate promote without overwrite -> 409 already_exists.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/promote", "admin-tok", map[string]any{
		"work_dir": dirA,
		"name":     "sample-report",
	})
	var conflictBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&conflictBody); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || conflictBody.Error.Code != "already_exists" {
		t.Fatalf("duplicate promote status=%d body=%+v, want 409 already_exists", resp.StatusCode, conflictBody)
	}

	// Promoted workflow is visible from a second workspace dirB with source="global".
	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows?work_dir="+dirB, "admin-tok", nil)
	var listB struct {
		Workflows []wfsvc.WorkflowDescriptor `json:"workflows"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listB); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(listB.Workflows) != 1 || listB.Workflows[0].Name != "sample-report" || listB.Workflows[0].Source != "global" {
		t.Fatalf("dirB workflows = %+v", listB.Workflows)
	}

	// Edit global copy via PUT /v1/workflows/script with scope="global" (must NOT create project copy in dirB).
	updatedSrc := strings.Replace(testArtifactWFSource, "Generates a markdown report artifact", "Updated global report", 1)
	resp = doWFReq(t, ts.URL, http.MethodPut, "/v1/workflows/script", "admin-tok", map[string]any{
		"work_dir":    dirB,
		"scope":       "global",
		"name":        "sample-report",
		"source_code": updatedSrc,
	})
	var savedGlobal wfsvc.ScriptDetail
	if err := json.NewDecoder(resp.Body).Decode(&savedGlobal); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || savedGlobal.Source != "global" || !strings.Contains(savedGlobal.Description, "Updated global report") {
		t.Fatalf("save global status=%d detail=%+v", resp.StatusCode, savedGlobal)
	}
	if _, err := os.Stat(filepath.Join(workflow.WorkflowDir(dirB), "sample-report.dwf.js")); err == nil {
		t.Fatal("expected scope=global save not to create a project copy in dirB")
	}

	// Promote with overwrite=true and move=true removes the project copy in dirA.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/promote", "admin-tok", map[string]any{
		"work_dir":  dirA,
		"name":      "sample-report",
		"overwrite": true,
		"move":      true,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("promote overwrite+move status=%d, want 200", resp.StatusCode)
	}
	if _, err := os.Stat(filepath.Join(workflow.WorkflowDir(dirA), "sample-report.dwf.js")); !os.IsNotExist(err) {
		t.Fatalf("expected project copy in dirA to be removed after move=true, err=%v", err)
	}
}

func TestWorkflowDeleteScriptAndRun(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	_, wfMgr, srv, roTok := newTestWorkflowEnv(t, workDir, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if _, err := wfMgr.SaveScript(workDir, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.SaveScript(workDir, "slow-wf", testSlowWFSource); err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.SaveScriptInScope(workDir, "global", "global-only", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}

	// Readonly token rejected with 403 on both DELETE routes.
	resp := doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=sample-report&work_dir="+workDir, roTok, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("readonly DELETE script status=%d, want 403", resp.StatusCode)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/runs/some-run?work_dir="+workDir, roTok, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("readonly DELETE run status=%d, want 403", resp.StatusCode)
	}

	// Traversal inputs rejected with 400.
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=..%2Fevil&work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal DELETE script status=%d, want 400", resp.StatusCode)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=sample-report&scope=bogus&work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid scope DELETE script status=%d, want 400", resp.StatusCode)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/runs/..%2Fescape?work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal DELETE run status=%d, want 400", resp.StatusCode)
	}

	// Delete project script -> 204, second delete -> 404.
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=sample-report&work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE project script status=%d, want 204", resp.StatusCode)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=sample-report&work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("second DELETE project script status=%d, want 404", resp.StatusCode)
	}

	// Delete global script with scope=global -> 204.
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/script?name=global-only&scope=global&work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE global script status=%d, want 204", resp.StatusCode)
	}

	// Start slow run -> DELETE while active returns 409 run_active.
	rv, err := wfMgr.StartRun(t.Context(), wfsvc.RunRequest{
		WorkDir: workDir,
		Name:    "slow-wf",
	})
	if err != nil {
		t.Fatal(err)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/runs/"+rv.RunID+"?work_dir="+workDir, "admin-tok", nil)
	var activeErr struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&activeErr); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || activeErr.Error.Code != "run_active" {
		t.Fatalf("DELETE active run status=%d body=%+v, want 409 run_active", resp.StatusCode, activeErr)
	}

	// Cancel and wait, then DELETE -> 204 and GET -> 404.
	if err := wfMgr.CancelRun(rv.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.WaitRun(t.Context(), rv.RunID); err != nil {
		t.Fatal(err)
	}
	resp = doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/runs/"+rv.RunID+"?work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE finished run status=%d, want 204", resp.StatusCode)
	}
	resp = doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+rv.RunID+"?work_dir="+workDir, "admin-tok", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET deleted run status=%d, want 404", resp.StatusCode)
	}

	// Verify POST /v1/workflows/clean returns snake_case JSON fields.
	resp = doWFReq(t, ts.URL, http.MethodPost, "/v1/workflows/clean", "admin-tok", map[string]any{
		"work_dir":         workDir,
		"older_than_hours": 168,
		"dry_run":          true,
	})
	rawClean, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/workflows/clean status=%d body=%s", resp.StatusCode, string(rawClean))
	}
	var cleanMap map[string]any
	if err := json.Unmarshal(rawClean, &cleanMap); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"removed_runs", "removed_worktrees", "skipped", "freed_bytes"} {
		if _, ok := cleanMap[key]; !ok {
			t.Fatalf("clean response missing snake_case key %q: %s", key, string(rawClean))
		}
	}
}

func TestWorkflowFindingsReportPersistsToFindingsDB(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	m, wfMgr, srv, _ := newTestWorkflowEnv(t, workDir, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	fSvc, err := findings.NewService(findings.Config{
		DBPath:          filepath.Join(t.TempDir(), "findings.db"),
		AppHome:         t.TempDir(),
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fSvc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fSvc.Close(context.Background()) })
	m.SetFindingsService(fSvc)

	const findingsWF = `/* deepai-workflow
name: audit-findings
description: Persists findings directly to findings.db
*/
workflow(async () => {
  phase("report");
  const r1 = await findings.report([
    {
      title: "Race on session map",
      detail: "Concurrent writes to session map without mutex",
      severity: "critical",
      files: ["pkg/session/map.go"],
      evidence: "map.go:42",
      dedupKey: "race-session-map",
    },
    {
      title: "Unbounded retry loop",
      detail: "Retry loop lacks max attempts",
      severity: "medium",
      files: ["pkg/client/retry.go"],
    },
  ]);
  const r2 = await findings.report({
    title: "Race on session map",
    detail: "Duplicate report in same run",
    severity: "high",
    files: ["pkg/session/map.go"],
    dedupKey: "race-session-map",
  });
  return { r1, r2 };
});
`
	if _, err := wfMgr.SaveScript(workDir, "audit-findings", findingsWF); err != nil {
		t.Fatalf("SaveScript: %v", err)
	}

	rv, err := wfMgr.StartRun(t.Context(), wfsvc.RunRequest{
		WorkDir: workDir,
		Name:    "audit-findings",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	done, err := wfMgr.WaitRun(t.Context(), rv.RunID)
	if err != nil {
		t.Fatalf("WaitRun: %v", err)
	}
	if done.Outcome != workflow.OutcomeOK {
		t.Fatalf("Outcome = %s (err=%s), want ok", done.Outcome, done.Error)
	}
	if done.FindingsRecorded != 3 {
		t.Fatalf("FindingsRecorded = %d, want 3", done.FindingsRecorded)
	}

	items, err := fSvc.Store().ListFindings(t.Context(), findings.ListOptions{
		WorkDir: workDir,
		Status:  findings.StatusOpen,
	})
	if err != nil {
		t.Fatalf("ListFindings: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("persisted findings = %d, want 2 deduplicated rows: %+v", len(items), items)
	}
	var sawDeduped bool
	for _, it := range items {
		if it.Source != findings.SourceWorkflow || it.SignalKind != findings.SignalWorkflowReport {
			t.Fatalf("unexpected source/signal: %+v", it)
		}
		if it.Title == "Race on session map" {
			sawDeduped = true
			if it.Severity != findings.SeverityHigh || it.OccurrenceCount != 2 {
				t.Fatalf("deduped finding = %+v, want severity=high occurrence_count=2", it)
			}
		}
	}
	if !sawDeduped {
		t.Fatalf("missing deduplicated finding in %+v", items)
	}
}

func TestWorkflowNonAdminCrossWorkspaceAndGlobalIsolation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	secretDir := t.TempDir()
	m, wfMgr, _, roTok := newTestWorkflowEnv(t, workDir, nil)

	tokStore := NewMemoryTokenStore()
	userRec, err := tokStore.CreateToken(t.Context(), CreateTokenRequest{
		Name: "user-test",
		Role: RoleUser,
	})
	if err != nil {
		t.Fatal(err)
	}
	roRec, err := tokStore.CreateToken(t.Context(), CreateTokenRequest{
		Name: "ro-test",
		Role: RoleReadOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = roTok
	srv := NewServer(ServerOptions{
		Manager:      m,
		Token:        "admin-tok",
		Tokens:       tokStore,
		DisableWebUI: true,
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if _, err := wfMgr.SaveScript(workDir, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.SaveScriptInScope(workDir, "global", "shared-global", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}

	// Non-admin RoleUser cannot write/delete global scripts or promote to global.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPut, "/v1/workflows/script", map[string]any{"work_dir": workDir, "scope": "global", "name": "pwn", "source_code": testArtifactWFSource}},
		{http.MethodDelete, "/v1/workflows/script?name=shared-global&scope=global&work_dir=" + workDir, nil},
		{http.MethodPost, "/v1/workflows/promote", map[string]any{"work_dir": workDir, "name": "sample-report"}},
	} {
		r := doWFReq(t, ts.URL, tc.method, tc.path, userRec.Token, tc.body)
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("non-admin %s %s status=%d, want 403", tc.method, tc.path, r.StatusCode)
		}
	}

	// Admin runs a workflow in an unregistered secretDir; non-admin tokens cannot inspect/read/delete it without work_dir.
	if _, err := wfMgr.SaveScript(secretDir, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}
	secretRun, err := wfMgr.StartRun(t.Context(), wfsvc.RunRequest{
		WorkDir: secretDir,
		Name:    "sample-report",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wfMgr.WaitRun(t.Context(), secretRun.RunID); err != nil {
		t.Fatal(err)
	}

	for _, tok := range []string{userRec.Token, roRec.Token} {
		for _, p := range []string{
			"/v1/workflows/runs/" + secretRun.RunID,
			"/v1/workflows/runs/" + secretRun.RunID + "/events",
			"/v1/workflows/runs/" + secretRun.RunID + "/artifacts/report.md",
		} {
			r := doWFReq(t, ts.URL, http.MethodGet, p, tok, nil)
			r.Body.Close()
			if r.StatusCode != http.StatusForbidden {
				t.Fatalf("cross-workspace GET %s status=%d, want 403", p, r.StatusCode)
			}
		}
	}
	delResp := doWFReq(t, ts.URL, http.MethodDelete, "/v1/workflows/runs/"+secretRun.RunID, userRec.Token, nil)
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-workspace DELETE run status=%d, want 403", delResp.StatusCode)
	}
}

func TestWorkflowArtifactStoredXSSHeaders(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	_, wfMgr, srv, _ := newTestWorkflowEnv(t, workDir, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if _, err := wfMgr.SaveScript(workDir, "sample-report", testArtifactWFSource); err != nil {
		t.Fatal(err)
	}
	rv, err := wfMgr.StartRun(t.Context(), wfsvc.RunRequest{
		WorkDir: workDir,
		Name:    "sample-report",
	})
	if err != nil {
		t.Fatal(err)
	}
	done, err := wfMgr.WaitRun(t.Context(), rv.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(done.OutDir, "xss.html"), []byte("<script>alert(1)</script>"), 0o644); err != nil {
		t.Fatal(err)
	}

	resp := doWFReq(t, ts.URL, http.MethodGet, "/v1/workflows/runs/"+done.RunID+"/artifacts/xss.html?work_dir="+workDir, "admin-tok", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET xss.html status=%d, want 200", resp.StatusCode)
	}
	if csp := resp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "sandbox") {
		t.Fatalf("CSP = %q, want sandbox policy", csp)
	}
	if cd := resp.Header.Get("Content-Disposition"); !strings.HasPrefix(cd, "attachment") {
		t.Fatalf("Content-Disposition = %q, want attachment", cd)
	}
}
