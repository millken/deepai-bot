package wfsvc

import (
	"context"
	"testing"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

func TestWorkflowDisableFindingsFromRequestAndContext(t *testing.T) {
	workDir := t.TempDir()
	finCh := make(chan RunView, 4)
	m := newTestManager(t, workDir, func(ev WireEvent) {
		if ev.Kind == EventRunFinished {
			if rv, ok := ev.Payload.(RunView); ok {
				finCh <- rv
			}
		}
	})
	if _, err := m.SaveScript(workDir, "sample-report", sampleArtifactWorkflow); err != nil {
		t.Fatal(err)
	}

	// Tool call under DisableFindings context propagates onto RunView and EventRunFinished.
	var runTool models.Tool
	for _, tool := range m.Tools(workDir) {
		if tool.Name == "workflow_run" {
			runTool = tool
			break
		}
	}
	ctx := findings.WithDisableFindings(context.Background(), true)
	res, err := runTool.Handler(ctx, models.ToolCall{
		ID: "c1", Name: "workflow_run",
		Arguments: map[string]any{"name": "sample-report", "wait": true},
	})
	if err != nil || res.Status != models.CallStatusCompleted {
		t.Fatalf("workflow_run failed: res=%+v err=%v", res, err)
	}
	select {
	case rv := <-finCh:
		if !rv.DisableFindings {
			t.Fatalf("expected EventRunFinished RunView.DisableFindings=true, got %+v", rv)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for EventRunFinished")
	}

	// Explicit false with clean context stays false.
	started, err := m.StartRun(context.Background(), RunRequest{
		WorkDir: workDir, Name: "sample-report", DisableFindings: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if started.DisableFindings {
		t.Fatalf("expected DisableFindings=false, got %+v", started)
	}
	select {
	case rv := <-finCh:
		if rv.DisableFindings {
			t.Fatalf("expected EventRunFinished RunView.DisableFindings=false, got %+v", rv)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second EventRunFinished")
	}
}
