package wfsvc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/workflow"
)

func TestReadArtifactRejectsForgedSummaryOutDir(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	outsideDir := t.TempDir()
	secretPath := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("TOP-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}

	m := newTestManager(t, workDir, nil)

	// 1. Forge summary.json with out_dir and work_dir pointing outside the runs directory.
	runID := "20260101-000000-forged"
	runDir := filepath.Join(workflow.DefaultRunsDir(workDir), runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	forged, err := json.Marshal(map[string]any{
		"run_id":   runID,
		"name":     "forged",
		"work_dir": outsideDir,
		"out_dir":  outsideDir,
		"outcome":  "ok",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "summary.json"), forged, 0o644); err != nil {
		t.Fatal(err)
	}

	view, err := m.GetRun(runID, workDir)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if view.OutDir != runDir {
		t.Fatalf("OutDir = %q, want %q (must not trust forged summary.json out_dir)", view.OutDir, runDir)
	}
	if _, _, err := m.ReadArtifact(runID, workDir, "secret.txt"); err == nil {
		t.Fatal("expected ReadArtifact to fail when summary.json out_dir is forged")
	}

	// 2. Symlinked run directory inside runs/ pointing outside must also be rejected.
	symRunID := "20260101-000001-symrun"
	symRunDir := filepath.Join(workflow.DefaultRunsDir(workDir), symRunID)
	if err := os.WriteFile(filepath.Join(outsideDir, "summary.json"), forged, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, symRunDir); err == nil {
		if _, _, err := m.ReadArtifact(symRunID, workDir, "secret.txt"); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("ReadArtifact symlinked run dir err = %v, want ErrInvalidPath", err)
		}
	}
}

func TestToolsConfinedToDefaultWorkDir(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	otherDir := t.TempDir()

	m := newTestManager(t, workDir, nil)
	if _, err := m.SaveScript(workDir, "local-wf", sampleArtifactWorkflow); err != nil {
		t.Fatal(err)
	}
	if _, err := m.SaveScript(otherDir, "secret-other-wf", sampleArtifactWorkflow); err != nil {
		t.Fatal(err)
	}

	var listTool models.Tool
	for _, tl := range m.Tools(workDir) {
		if props, ok := tl.InputSchema["properties"].(map[string]any); ok {
			if _, has := props["work_dir"]; has {
				t.Errorf("tool %q must not expose work_dir in schema", tl.Name)
			}
		}
		if tl.Name == "workflow_list" {
			listTool = tl
		}
	}

	res, err := listTool.Handler(context.Background(), models.ToolCall{
		ID:        "1",
		Name:      "workflow_list",
		Arguments: map[string]any{"work_dir": otherDir},
	})
	if err != nil || res.Status != models.CallStatusCompleted {
		t.Fatalf("workflow_list failed: status=%s err=%v toolErr=%s", res.Status, err, res.Error)
	}
	if strings.Contains(res.Content, "secret-other-wf") {
		t.Fatalf("workflow_list escaped defaultWorkDir into otherDir: %s", res.Content)
	}
	if !strings.Contains(res.Content, "sample-report") {
		t.Fatalf("workflow_list missing local workflow: %s", res.Content)
	}
}
