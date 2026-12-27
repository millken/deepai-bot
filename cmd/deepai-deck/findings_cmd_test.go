package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/millken/deepai-deck/internal/findings"
)

func TestFindingsCLIRoundTripOffline(t *testing.T) {
	home := t.TempDir()
	projA := t.TempDir()
	projB := t.TempDir()

	prevHomeFn := deckHomeFn
	deckHomeFn = func() string { return home }
	t.Cleanup(func() { deckHomeFn = prevHomeFn })

	runCLI := func(args ...string) (string, error) {
		t.Helper()
		var out, errBuf bytes.Buffer
		cmd := newFindingsCmd()
		cmd.SetOut(&out)
		cmd.SetErr(&errBuf)
		cmd.SetArgs(args)
		cmd.SilenceErrors = true
		cmd.SilenceUsage = true
		err := cmd.Execute()
		return out.String(), err
	}

	// Add one project_domain and one agent_invariant finding.
	out, err := runCLI("add", "-w", projA, "--title", "Missing lock", "--axis", findings.AxisProjectDomain, "guard map access")
	if err != nil {
		t.Fatalf("add projA: %v (out=%s)", err, out)
	}
	idA, _, _ := strings.Cut(strings.TrimSpace(out), " ")
	if !strings.HasPrefix(idA, "fnd_") {
		t.Fatalf("unexpected finding id output: %q", out)
	}

	out, err = runCLI("add", "-w", projB, "--title", "Tool retry loop", "--axis", findings.AxisAgentInvariant, "retry same target", "--json")
	if err != nil {
		t.Fatalf("add projB: %v (out=%s)", err, out)
	}
	var createdB findings.Finding
	if err := json.Unmarshal([]byte(out), &createdB); err != nil {
		t.Fatalf("decode add json: %v (out=%s)", err, out)
	}
	if createdB.ID == "" || createdB.Axis != findings.AxisAgentInvariant {
		t.Fatalf("unexpected createdB: %+v", createdB)
	}

	// List open findings filtered by workspace.
	out, err = runCLI("list", "-w", projA, "--json")
	if err != nil {
		t.Fatalf("list projA: %v", err)
	}
	var listA struct {
		Findings []findings.Finding `json:"findings"`
	}
	if err := json.Unmarshal([]byte(out), &listA); err != nil {
		t.Fatalf("decode listA: %v", err)
	}
	if len(listA.Findings) != 1 || listA.Findings[0].ID != idA {
		t.Fatalf("listA = %+v, want only %s", listA.Findings, idA)
	}

	// Status reports both projects.
	out, err = runCLI("status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out, filepath.Base(projA)) || !strings.Contains(out, filepath.Base(projB)) {
		t.Fatalf("status output missing projects: %s", out)
	}

	// Resolve first finding and confirm list hides it unless --all is passed.
	if _, err := runCLI("resolve", idA); err != nil {
		t.Fatalf("resolve %s: %v", idA, err)
	}
	out, err = runCLI("list", "-w", projA)
	if err != nil {
		t.Fatalf("list projA after resolve: %v", err)
	}
	if !strings.Contains(out, "No findings found") {
		t.Fatalf("expected resolved finding excluded from default list, got: %s", out)
	}
	out, err = runCLI("list", "-w", projA, "--all")
	if err != nil {
		t.Fatalf("list projA --all: %v", err)
	}
	if !strings.Contains(out, idA) || !strings.Contains(out, findings.StatusResolved) {
		t.Fatalf("expected resolved finding in --all list, got: %s", out)
	}

	// Dismiss second finding with reason.
	if _, err := runCLI("dismiss", createdB.ID, "--reason", "not actionable"); err != nil {
		t.Fatalf("dismiss %s: %v", createdB.ID, err)
	}
	out, err = runCLI("list", "-w", projB, "--all", "--json")
	if err != nil {
		t.Fatalf("list projB --all: %v", err)
	}
	var listB struct {
		Findings []findings.Finding `json:"findings"`
	}
	if err := json.Unmarshal([]byte(out), &listB); err != nil {
		t.Fatalf("decode listB: %v", err)
	}
	if len(listB.Findings) != 1 || listB.Findings[0].Status != findings.StatusDismissed || listB.Findings[0].DismissReason != "not actionable" {
		t.Fatalf("unexpected listB after dismiss: %+v", listB.Findings)
	}

	// Offline export-invariants writes JSONL once and is idempotent.
	exportFile := filepath.Join(t.TempDir(), "invariants.jsonl")
	if _, err := runCLI("export-invariants", "-o", exportFile); err != nil {
		t.Fatalf("export-invariants 1: %v", err)
	}
	raw1, err := os.ReadFile(exportFile)
	if err != nil {
		t.Fatalf("read exportFile: %v", err)
	}
	lines1 := strings.Split(strings.TrimSpace(string(raw1)), "\n")
	if len(lines1) != 1 || !strings.Contains(lines1[0], createdB.ID) {
		t.Fatalf("unexpected invariants export: %q", string(raw1))
	}
	if _, err := runCLI("export-invariants", "-o", exportFile); err != nil {
		t.Fatalf("export-invariants 2: %v", err)
	}
	raw2, err := os.ReadFile(exportFile)
	if err != nil {
		t.Fatalf("read exportFile 2: %v", err)
	}
	if strings.TrimSpace(string(raw2)) != "" {
		t.Fatalf("expected second export-invariants to be empty, got: %q", string(raw2))
	}

	// Commands requiring a running daemon fail clearly when offline.
	if _, err := runCLI("fix", idA, "--action", "swarm"); err == nil || !strings.Contains(err.Error(), "daemon") {
		t.Fatalf("expected offline fix --action swarm error mentioning daemon, got: %v", err)
	}
	if _, err := runCLI("fix", idA, "--action", "skill"); err == nil || !strings.Contains(err.Error(), "daemon") {
		t.Fatalf("expected offline fix --action skill error mentioning daemon, got: %v", err)
	}
	if _, err := runCLI("triage", "-w", projA); err == nil || !strings.Contains(err.Error(), "daemon") {
		t.Fatalf("expected offline triage error mentioning daemon, got: %v", err)
	}
}
