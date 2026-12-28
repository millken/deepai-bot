package wfsvc

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/subagent"
	"github.com/millken/deepai/pkg/workflow"
)

type noopExecutor struct{}

func (noopExecutor) Execute(_ context.Context, _ *subagent.Task, _ func(subagent.TaskEvent)) (subagent.ExecutionResult, error) {
	return subagent.ExecutionResult{Result: "ok"}, nil
}

func newTestManager(t *testing.T, workDir string, onEvent func(WireEvent)) *Manager {
	t.Helper()
	m, err := NewManager(Options{
		DefaultWorkDir: workDir,
		OnEvent:        onEvent,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	m.newExecutorFn = func(_, _ string) (executorBuildResult, error) {
		return executorBuildResult{executor: noopExecutor{}}, nil
	}
	t.Cleanup(m.Close)
	return m
}

const sampleArtifactWorkflow = `/* deepai-workflow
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

const slowWorkflow = `/* deepai-workflow
name: slow-wf
description: Sleeps via world.run until cancelled
*/
workflow(async () => {
  phase("wait");
  await world.run("sh", ["-c", "sleep 30"], { timeoutMs: 35000 });
  return { done: true };
});
`

func TestSaveScriptListValidateAndTraversal(t *testing.T) {
	workDir := t.TempDir()
	m := newTestManager(t, workDir, nil)

	// Path traversal attempts must be rejected with ErrInvalidPath.
	for _, bad := range []string{"../evil", "a/b", `a\b`, "..", "", "foo/../bar"} {
		if _, err := m.SaveScript(workDir, bad, sampleArtifactWorkflow); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("SaveScript(%q) err = %v, want ErrInvalidPath", bad, err)
		}
	}

	// Invalid source must fail validation and not write to disk.
	invalidSrc := `workflow("not a function");`
	detail, err := m.SaveScript(workDir, "broken", invalidSrc)
	if err == nil {
		t.Fatal("expected SaveScript with invalid source to fail")
	}
	if detail == nil || detail.Valid {
		t.Fatalf("expected invalid ScriptDetail, got %+v", detail)
	}
	if _, serr := os.Stat(filepath.Join(workflow.WorkflowDir(workDir), "broken.dwf.js")); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("invalid script should not be written, stat err = %v", serr)
	}

	// Valid save works atomically and supports .dwf.js suffix stripping.
	saved, err := m.SaveScript(workDir, "sample-report.dwf.js", sampleArtifactWorkflow)
	if err != nil {
		t.Fatalf("SaveScript valid: %v", err)
	}
	if !saved.Valid || saved.Name != "sample-report" || saved.Source != "project" {
		t.Fatalf("unexpected saved descriptor: %+v", saved.WorkflowDescriptor)
	}

	// ListWorkflows discovers the saved project script.
	list, err := m.ListWorkflows(workDir)
	if err != nil {
		t.Fatalf("ListWorkflows: %v", err)
	}
	found := false
	for _, it := range list {
		if it.Name == "sample-report" && it.Source == "project" && it.Valid {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected sample-report in ListWorkflows, got %+v", list)
	}

	// GetScript loads source back.
	got, err := m.GetScript(workDir, "sample-report")
	if err != nil {
		t.Fatalf("GetScript: %v", err)
	}
	if got.SourceCode != sampleArtifactWorkflow || !got.Valid {
		t.Fatalf("GetScript mismatch: valid=%v len=%d", got.Valid, len(got.SourceCode))
	}

	// Validate supports both inline source and stored name.
	if _, err := m.Validate(workDir, "", sampleArtifactWorkflow); err != nil {
		t.Fatalf("Validate inline: %v", err)
	}
	if _, err := m.Validate(workDir, "sample-report", ""); err != nil {
		t.Fatalf("Validate stored: %v", err)
	}

	// GetScript must reject arbitrary absolute paths, traversal, and non-.dwf.js files.
	wfDir := workflow.WorkflowDir(workDir)
	_ = os.WriteFile(filepath.Join(wfDir, "notes.txt"), []byte("not a workflow"), 0o644)
	outsideWF := filepath.Join(t.TempDir(), "outside.dwf.js")
	_ = os.WriteFile(outsideWF, []byte(sampleArtifactWorkflow), 0o644)
	for _, bad := range []string{"/etc/passwd", "../outside.dwf.js", outsideWF, "notes.txt"} {
		if _, err := m.GetScript(workDir, bad); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("GetScript(%q) err = %v, want ErrInvalidPath", bad, err)
		}
	}

	// Symlink inside .deepai/workflows pointing outside must be rejected.
	linkWF := filepath.Join(wfDir, "escape.dwf.js")
	if err := os.Symlink(outsideWF, linkWF); err == nil {
		if _, err := m.GetScript(workDir, "escape"); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("GetScript symlink escape err = %v, want ErrInvalidPath", err)
		}
	}

	// SaveScript must reject a symlinked .deepai/workflows directory escaping workDir.
	symWorkDir := t.TempDir()
	escapeDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(symWorkDir, ".deepai"), 0o755); err == nil {
		if err := os.Symlink(escapeDir, filepath.Join(symWorkDir, ".deepai", "workflows")); err == nil {
			if _, err := m.SaveScript(symWorkDir, "escaped", sampleArtifactWorkflow); !errors.Is(err, ErrInvalidPath) {
				t.Errorf("SaveScript symlinked workflows dir err = %v, want ErrInvalidPath", err)
			}
		}
	}
}

func TestStartWaitEventsArtifactsAndHistoricalReload(t *testing.T) {
	workDir := t.TempDir()

	var evMu sync.Mutex
	var wireEvents []WireEvent
	m := newTestManager(t, workDir, func(we WireEvent) {
		evMu.Lock()
		wireEvents = append(wireEvents, we)
		evMu.Unlock()
	})

	if _, err := m.SaveScript(workDir, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript: %v", err)
	}

	// Fail fast on unknown arg before launching a run.
	if _, err := m.StartRun(context.Background(), RunRequest{
		WorkDir: workDir,
		Name:    "sample-report",
		Args:    map[string]string{"nope": "1"},
	}); err == nil {
		t.Fatal("expected StartRun with unknown arg to fail")
	}

	started, err := m.StartRun(context.Background(), RunRequest{
		WorkDir:       workDir,
		Name:          "sample-report",
		Args:          map[string]string{"target": "deepai"},
		TriggerSource: "api",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	if started.RunID == "" || started.OutDir == "" {
		t.Fatalf("expected RunID and OutDir, got %+v", started)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	done, err := m.WaitRun(ctx, started.RunID)
	if err != nil {
		t.Fatalf("WaitRun: %v", err)
	}
	if done.Outcome != workflow.OutcomeOK {
		t.Fatalf("outcome = %s (err=%s), want ok", done.Outcome, done.Error)
	}
	if done.Live {
		t.Fatal("finished run should have Live=false")
	}
	if done.Request == nil || done.Request.Args["target"] != "deepai" || done.Request.Concurrency != 4 {
		t.Fatalf("finished run lost its request: %+v", done.Request)
	}
	if done.PrimaryArtifact == "" || len(done.Artifacts) != 2 {
		t.Fatalf("unexpected artifacts: primary=%q count=%d", done.PrimaryArtifact, len(done.Artifacts))
	}
	if filepath.IsAbs(done.PrimaryArtifact) || filepath.IsAbs(done.Artifacts[0].Path) {
		t.Fatalf("artifact paths must be relative to OutDir: primary=%q first=%q", done.PrimaryArtifact, done.Artifacts[0].Path)
	}
	// Reading directly via the returned ArtifactRecord.Path and PrimaryArtifact must succeed.
	if _, _, err := m.ReadArtifact(done.RunID, workDir, done.Artifacts[0].Path); err != nil {
		t.Fatalf("ReadArtifact(done.Artifacts[0].Path=%q): %v", done.Artifacts[0].Path, err)
	}
	if _, _, err := m.ReadArtifact(done.RunID, workDir, done.PrimaryArtifact); err != nil {
		t.Fatalf("ReadArtifact(done.PrimaryArtifact=%q): %v", done.PrimaryArtifact, err)
	}

	// Verify summary.json and events.jsonl exist on disk.
	if _, err := os.Stat(filepath.Join(done.OutDir, "summary.json")); err != nil {
		t.Fatalf("summary.json missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(done.OutDir, "events.jsonl")); err != nil {
		t.Fatalf("events.jsonl missing: %v", err)
	}

	// Verify WireEvent lifecycle ordering.
	evMu.Lock()
	kinds := make([]string, len(wireEvents))
	for i, we := range wireEvents {
		kinds[i] = we.Kind
	}
	evMu.Unlock()
	if len(kinds) < 3 || kinds[0] != EventRunStarted || kinds[len(kinds)-1] != EventRunFinished {
		t.Fatalf("unexpected wire event order: %v", kinds)
	}

	// Verify GetRunEvents pagination.
	evs, total, err := m.GetRunEvents(done.RunID, workDir, 0, 100)
	if err != nil {
		t.Fatalf("GetRunEvents: %v", err)
	}
	if total == 0 || len(evs) != total {
		t.Fatalf("GetRunEvents got len=%d total=%d", len(evs), total)
	}
	sliced, total2, err := m.GetRunEvents(done.RunID, workDir, 1, 2)
	if err != nil {
		t.Fatalf("GetRunEvents slice: %v", err)
	}
	if total2 != total || (total > 1 && len(sliced) == 0) {
		t.Fatalf("GetRunEvents slice mismatch: len=%d total2=%d total=%d", len(sliced), total2, total)
	}

	// Verify ReadArtifact + path traversal rejection.
	body, ct, err := m.ReadArtifact(done.RunID, workDir, "report.md")
	if err != nil {
		t.Fatalf("ReadArtifact report.md: %v", err)
	}
	if !strings.Contains(string(body), "Report for deepai") || !strings.HasPrefix(ct, "text/markdown") {
		t.Fatalf("unexpected artifact: ct=%q body=%q", ct, string(body))
	}
	for _, bad := range []string{"../summary.json", "/etc/passwd", "sub/../../secret"} {
		if _, _, err := m.ReadArtifact(done.RunID, workDir, bad); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("ReadArtifact(%q) err = %v, want ErrInvalidPath", bad, err)
		}
	}

	// Symlink escape inside OutDir must be rejected.
	outsideFile := filepath.Join(workDir, "secret.txt")
	_ = os.WriteFile(outsideFile, []byte("secret"), 0o644)
	linkPath := filepath.Join(done.OutDir, "escape.txt")
	if err := os.Symlink(outsideFile, linkPath); err == nil {
		if _, _, err := m.ReadArtifact(done.RunID, workDir, "escape.txt"); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("ReadArtifact symlink escape err = %v, want ErrInvalidPath", err)
		}
	}

	// Historical reload via a brand new Manager (also include an incomplete run with only events.jsonl).
	incompleteDir := filepath.Join(workflow.DefaultRunsDir(workDir), "20260101-000000-abc123")
	if err := os.MkdirAll(incompleteDir, 0o755); err != nil {
		t.Fatalf("mkdir incompleteDir: %v", err)
	}
	evLine, _ := json.Marshal(workflow.Event{Timestamp: time.Now().UTC().Add(-time.Hour), Type: "phase", Phase: "scan"})
	_ = os.WriteFile(filepath.Join(incompleteDir, "events.jsonl"), append(evLine, '\n'), 0o644)

	m2 := newTestManager(t, workDir, nil)
	runs, err := m2.ListRuns(workDir, 10)
	if err != nil {
		t.Fatalf("ListRuns reload: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("expected 2 reloaded runs, got %d: %+v", len(runs), runs)
	}
	if runs[0].RunID != done.RunID || runs[0].Outcome != workflow.OutcomeOK {
		t.Fatalf("newest run mismatch: %+v", runs[0])
	}
	if runs[0].Request == nil || runs[0].Request.Args["target"] != "deepai" {
		t.Fatalf("reloaded run lost request.json: %+v", runs[0].Request)
	}
	if runs[1].Request != nil {
		t.Fatalf("incomplete run without request.json should have nil Request: %+v", runs[1].Request)
	}
	if runs[1].RunID != "20260101-000000-abc123" || runs[1].Outcome != workflow.OutcomeError || runs[1].Error != "interrupted" {
		t.Fatalf("incomplete run mismatch: %+v", runs[1])
	}

	// Historical events can be read from disk.
	histEvs, histTotal, err := m2.GetRunEvents(done.RunID, workDir, 0, 100)
	if err != nil || histTotal == 0 || len(histEvs) != histTotal {
		t.Fatalf("historical GetRunEvents: len=%d total=%d err=%v", len(histEvs), histTotal, err)
	}
}

func TestCancelRun(t *testing.T) {
	workDir := t.TempDir()
	m := newTestManager(t, workDir, nil)

	if _, err := m.SaveScript(workDir, "slow-wf", slowWorkflow); err != nil {
		t.Fatalf("SaveScript: %v", err)
	}
	started, err := m.StartRun(context.Background(), RunRequest{
		WorkDir: workDir,
		Name:    "slow-wf",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	if err := m.CancelRun(started.RunID); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done, err := m.WaitRun(ctx, started.RunID)
	if err != nil {
		t.Fatalf("WaitRun after cancel: %v", err)
	}
	if done.Outcome != workflow.OutcomeCancelled {
		t.Fatalf("outcome = %s (err=%s), want cancelled", done.Outcome, done.Error)
	}
}

func TestToolsInvocation(t *testing.T) {
	workDir := t.TempDir()
	m := newTestManager(t, workDir, nil)

	if _, err := m.SaveScript(workDir, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript: %v", err)
	}

	byName := make(map[string]models.Tool)
	for _, tl := range m.Tools(workDir) {
		byName[tl.Name] = tl
	}
	for _, want := range []string{"workflow_list", "workflow_validate", "workflow_run", "workflow_status", "workflow_author", "workflow_promote"} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("missing tool %q", want)
		}
	}

	ctx := context.Background()
	listRes, err := byName["workflow_list"].Handler(ctx, models.ToolCall{ID: "1", Name: "workflow_list"})
	if err != nil || listRes.Status != models.CallStatusCompleted || !strings.Contains(listRes.Content, "sample-report") {
		t.Fatalf("workflow_list: status=%s err=%v content=%s", listRes.Status, err, listRes.Content)
	}

	valRes, err := byName["workflow_validate"].Handler(ctx, models.ToolCall{
		ID:        "2",
		Name:      "workflow_validate",
		Arguments: map[string]any{"name": "sample-report"},
	})
	if err != nil || valRes.Status != models.CallStatusCompleted || !strings.Contains(valRes.Content, `"valid": true`) {
		t.Fatalf("workflow_validate: status=%s err=%v content=%s", valRes.Status, err, valRes.Content)
	}

	runRes, err := byName["workflow_run"].Handler(ctx, models.ToolCall{
		ID:   "3",
		Name: "workflow_run",
		Arguments: map[string]any{
			"name": "sample-report",
			"args": map[string]any{"target": "tooltest"},
			"wait": true,
		},
	})
	if err != nil || runRes.Status != models.CallStatusCompleted {
		t.Fatalf("workflow_run: status=%s err=%v toolErr=%s", runRes.Status, err, runRes.Error)
	}
	var rv RunView
	if err := json.Unmarshal([]byte(runRes.Content), &rv); err != nil {
		t.Fatalf("unmarshal workflow_run result: %v", err)
	}
	if rv.Outcome != workflow.OutcomeOK {
		t.Fatalf("workflow_run outcome=%s err=%s", rv.Outcome, rv.Error)
	}

	statusRes, err := byName["workflow_status"].Handler(ctx, models.ToolCall{
		ID:        "4",
		Name:      "workflow_status",
		Arguments: map[string]any{"run_id": rv.RunID, "include_events": true},
	})
	if err != nil || statusRes.Status != models.CallStatusCompleted || !strings.Contains(statusRes.Content, `"total_events"`) {
		t.Fatalf("workflow_status: status=%s err=%v content=%s", statusRes.Status, err, statusRes.Content)
	}
}

func TestGetRunAndEventsCrossWorkspaceWithoutWorkDir(t *testing.T) {
	defaultWD := t.TempDir()
	otherWD := t.TempDir()
	m := newTestManager(t, defaultWD, nil)

	if _, err := m.SaveScript(otherWD, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript otherWD: %v", err)
	}
	started, err := m.StartRun(context.Background(), RunRequest{
		WorkDir: otherWD,
		Name:    "sample-report",
	})
	if err != nil {
		t.Fatalf("StartRun otherWD: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done, err := m.WaitRun(ctx, started.RunID)
	if err != nil || done.Outcome != workflow.OutcomeOK {
		t.Fatalf("WaitRun otherWD: err=%v view=%+v", err, done)
	}

	// Lookup with empty workDir must find the in-memory run even when DefaultWorkDir differs.
	got, err := m.GetRun(done.RunID, "")
	if err != nil || got.RunID != done.RunID {
		t.Fatalf("GetRun(%q, \"\") err=%v got=%+v", done.RunID, err, got)
	}
	evs, total, err := m.GetRunEvents(done.RunID, "", 0, 50)
	if err != nil || total == 0 || len(evs) != total {
		t.Fatalf("GetRunEvents(%q, \"\") len=%d total=%d err=%v", done.RunID, len(evs), total, err)
	}
}

func TestPromoteToGlobalAndSaveScriptInScope(t *testing.T) {
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)

	workDir := t.TempDir()
	otherWD := t.TempDir()
	m := newTestManager(t, workDir, nil)

	if _, err := m.SaveScript(workDir, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript: %v", err)
	}

	// Promote (copy): destination is global, project copy remains.
	promoted, err := m.PromoteToGlobal(PromoteRequest{
		WorkDir: workDir,
		Name:    "sample-report",
	})
	if err != nil {
		t.Fatalf("PromoteToGlobal copy: %v", err)
	}
	if promoted.Source != "global" || !promoted.Valid {
		t.Fatalf("unexpected promoted detail: %+v", promoted.WorkflowDescriptor)
	}
	projectPath := filepath.Join(workflow.WorkflowDir(workDir), "sample-report.dwf.js")
	if _, err := os.Stat(projectPath); err != nil {
		t.Fatalf("expected project copy to remain after copy promote: %v", err)
	}

	// Duplicate without Overwrite must return ErrWorkflowExists.
	if _, err := m.PromoteToGlobal(PromoteRequest{
		WorkDir: workDir,
		Name:    "sample-report",
	}); !errors.Is(err, ErrWorkflowExists) {
		t.Fatalf("duplicate PromoteToGlobal err = %v, want ErrWorkflowExists", err)
	}

	// Promoted workflow is visible from another workspace with Source: "global".
	otherList, err := m.ListWorkflows(otherWD)
	if err != nil {
		t.Fatalf("ListWorkflows(otherWD): %v", err)
	}
	foundGlobal := false
	for _, it := range otherList {
		if it.Name == "sample-report" && it.Source == "global" && it.Valid {
			foundGlobal = true
		}
	}
	if !foundGlobal {
		t.Fatalf("expected promoted workflow in otherWD ListWorkflows, got %+v", otherList)
	}

	// Overwrite replaces existing global workflow.
	updatedSrc := strings.Replace(sampleArtifactWorkflow, "Generates a markdown report artifact", "Updated global report", 1)
	if _, err := m.SaveScript(workDir, "sample-report", updatedSrc); err != nil {
		t.Fatalf("SaveScript updated: %v", err)
	}
	overwritten, err := m.PromoteToGlobal(PromoteRequest{
		WorkDir:   workDir,
		Name:      "sample-report",
		Overwrite: true,
	})
	if err != nil {
		t.Fatalf("PromoteToGlobal overwrite: %v", err)
	}
	if !strings.Contains(overwritten.SourceCode, "Updated global report") {
		t.Fatalf("expected overwritten source in global, got %s", overwritten.Description)
	}

	// Move promotes to a new global name and removes the project copy.
	moved, err := m.PromoteToGlobal(PromoteRequest{
		WorkDir:    workDir,
		Name:       "sample-report",
		TargetName: "moved-report",
		Move:       true,
	})
	if err != nil {
		t.Fatalf("PromoteToGlobal move: %v", err)
	}
	if moved.Source != "global" || !strings.HasSuffix(moved.Path, "moved-report.dwf.js") {
		t.Fatalf("unexpected moved detail: %+v", moved.WorkflowDescriptor)
	}
	if _, err := os.Stat(projectPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected project copy removed after move, stat err = %v", err)
	}

	// SaveScriptInScope("global") updates global without creating a project copy.
	editedGlobalSrc := strings.Replace(updatedSrc, "Updated global report", "Edited directly in global", 1)
	globalSaved, err := m.SaveScriptInScope(otherWD, "global", "direct-global", editedGlobalSrc)
	if err != nil {
		t.Fatalf("SaveScriptInScope global: %v", err)
	}
	if globalSaved.Source != "global" || !strings.Contains(globalSaved.Path, filepath.Join(".deepai", "workflows", "direct-global.dwf.js")) {
		t.Fatalf("unexpected global save: %+v", globalSaved.WorkflowDescriptor)
	}
	if _, err := os.Stat(filepath.Join(workflow.WorkflowDir(otherWD), "direct-global.dwf.js")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("global save must not create project copy, stat err = %v", err)
	}

	// Invalid scope rejected.
	if _, err := m.SaveScriptInScope(workDir, "bogus", "x", sampleArtifactWorkflow); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("invalid scope err = %v, want ErrInvalidPath", err)
	}

	// Traversal, absolute outside paths, and promoting global-only workflows must fail.
	for _, bad := range []PromoteRequest{
		{WorkDir: workDir, Name: "../evil"},
		{WorkDir: workDir, Name: "/etc/passwd"},
		{WorkDir: workDir, Name: "direct-global"}, // exists only in global, not project
	} {
		if _, err := m.PromoteToGlobal(bad); err == nil {
			t.Errorf("PromoteToGlobal(%+v) expected error", bad)
		}
	}
	if _, err := m.SaveScript(workDir, "proj-ok", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript proj-ok: %v", err)
	}
	if _, err := m.PromoteToGlobal(PromoteRequest{WorkDir: workDir, Name: "proj-ok", TargetName: "../escape"}); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("target traversal err = %v, want ErrInvalidPath", err)
	}

	// Tool workflow_promote invocation works end-to-end.
	var promoteTool models.Tool
	for _, tl := range m.Tools(workDir) {
		if tl.Name == "workflow_promote" {
			promoteTool = tl
			break
		}
	}
	res, err := promoteTool.Handler(context.Background(), models.ToolCall{
		ID:        "p1",
		Name:      "workflow_promote",
		Arguments: map[string]any{"name": "proj-ok", "target_name": "tool-promoted"},
	})
	if err != nil || res.Status != models.CallStatusCompleted || !strings.Contains(res.Content, `"source": "global"`) {
		t.Fatalf("workflow_promote tool: status=%s err=%v toolErr=%s content=%s", res.Status, err, res.Error, res.Content)
	}
}

func TestDeleteScriptAndDeleteRun(t *testing.T) {
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)

	workDir := t.TempDir()
	m := newTestManager(t, workDir, nil)

	// Create project and global scripts.
	if _, err := m.SaveScript(workDir, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScript project: %v", err)
	}
	if _, err := m.SaveScriptInScope(workDir, "global", "shared-wf", sampleArtifactWorkflow); err != nil {
		t.Fatalf("SaveScriptInScope global: %v", err)
	}

	// Path traversal and invalid scope must fail with ErrInvalidPath.
	for _, tc := range []struct{ scope, name string }{
		{"project", "../evil"},
		{"project", "a/b"},
		{"global", "../evil"},
		{"bogus", "sample-report"},
	} {
		if err := m.DeleteScript(workDir, tc.scope, tc.name); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("DeleteScript(%q, %q) err = %v, want ErrInvalidPath", tc.scope, tc.name, err)
		}
	}

	// Symlink inside project workflows pointing outside must fail with ErrInvalidPath.
	outsideFile := filepath.Join(t.TempDir(), "ext.dwf.js")
	_ = os.WriteFile(outsideFile, []byte(sampleArtifactWorkflow), 0o644)
	linkPath := filepath.Join(workflow.WorkflowDir(workDir), "escape-del.dwf.js")
	if err := os.Symlink(outsideFile, linkPath); err == nil {
		if err := m.DeleteScript(workDir, "project", "escape-del"); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("DeleteScript symlink escape err = %v, want ErrInvalidPath", err)
		}
	}

	// Delete global script without touching project script.
	if err := m.DeleteScript(workDir, "global", "shared-wf"); err != nil {
		t.Fatalf("DeleteScript global: %v", err)
	}
	if err := m.DeleteScript(workDir, "global", "shared-wf"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("second DeleteScript global err = %v, want ErrWorkflowNotFound", err)
	}
	list, err := m.ListWorkflows(workDir)
	if err != nil {
		t.Fatalf("ListWorkflows: %v", err)
	}
	if len(list) != 1 || list[0].Name != "sample-report" || list[0].Source != "project" {
		t.Fatalf("expected only project sample-report remaining, got %+v", list)
	}

	// DeleteRun traversal rejected.
	for _, bad := range []string{"../x", "a/b", "", "foo..bar"} {
		if err := m.DeleteRun(bad, workDir); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("DeleteRun(%q) err = %v, want ErrInvalidPath", bad, err)
		}
	}

	// Active run cannot be deleted (ErrRunActive), and directory stays intact.
	if _, err := m.SaveScript(workDir, "slow-wf", slowWorkflow); err != nil {
		t.Fatalf("SaveScript slow-wf: %v", err)
	}
	started, err := m.StartRun(context.Background(), RunRequest{WorkDir: workDir, Name: "slow-wf"})
	if err != nil {
		t.Fatalf("StartRun slow-wf: %v", err)
	}
	if err := m.DeleteRun(started.RunID, workDir); !errors.Is(err, ErrRunActive) {
		t.Fatalf("DeleteRun active err = %v, want ErrRunActive", err)
	}
	if _, err := os.Stat(started.OutDir); err != nil {
		t.Fatalf("active run dir should remain intact: %v", err)
	}

	// Cancel and wait, then DeleteRun removes dir + in-memory entry.
	if err := m.CancelRun(started.RunID); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := m.WaitRun(ctx, started.RunID); err != nil {
		t.Fatalf("WaitRun: %v", err)
	}
	if err := m.DeleteRun(started.RunID, workDir); err != nil {
		t.Fatalf("DeleteRun finished: %v", err)
	}
	if _, err := os.Stat(started.OutDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("deleted run dir still exists, stat err = %v", err)
	}
	if _, err := m.GetRun(started.RunID, workDir); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("GetRun after delete err = %v, want ErrRunNotFound", err)
	}

	// Delete project script; deleting again returns ErrWorkflowNotFound.
	if err := m.DeleteScript(workDir, "project", "sample-report"); err != nil {
		t.Fatalf("DeleteScript project: %v", err)
	}
	if err := m.DeleteScript(workDir, "project", "sample-report"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("second DeleteScript project err = %v, want ErrWorkflowNotFound", err)
	}
}
