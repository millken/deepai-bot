package findings

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type fakeSwarmLauncher struct {
	gate  chan struct{}
	calls atomic.Int64
	err   error
}

func (l *fakeSwarmLauncher) LaunchFixSwarm(ctx context.Context, _ Finding, _ string, _ bool) (string, string, error) {
	l.calls.Add(1)
	if l.gate != nil {
		select {
		case <-l.gate:
		case <-ctx.Done():
			return "", "", ctx.Err()
		}
	}
	if l.err != nil {
		return "", "", l.err
	}
	return "sess-fix", "swarm-fix", nil
}

type fakeSkillValidator struct {
	err error
}

func (v fakeSkillValidator) Validate(context.Context, string, string, string) error {
	return v.err
}

func installFakeGH(t *testing.T, script string) {
	t.Helper()
	binDir := t.TempDir()
	ghPath := filepath.Join(binDir, "gh")
	if err := os.WriteFile(ghPath, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestActionSwarmConcurrentDoubleClick(t *testing.T) {
	t.Parallel()
	launcher := &fakeSwarmLauncher{gate: make(chan struct{})}
	metrics := newTestMetrics()
	svc, err := NewService(Config{
		DBPath:          filepath.Join(t.TempDir(), "findings.db"),
		AppHome:         t.TempDir(),
		SwarmLauncher:   launcher,
		Metrics:         metrics,
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	projDir := t.TempDir()
	f, err := svc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		Title:   "Fix race",
		Note:    "Protect shared map with mutex",
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Go(func() {
			_, errs[i] = svc.ActionSwarm(context.Background(), f.ID, nil)
		})
	}
	close(launcher.gate)
	wg.Wait()

	var okCount, conflictCount int
	for _, err := range errs {
		switch {
		case err == nil:
			okCount++
		case errors.Is(err, ErrConflict):
			conflictCount++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if okCount != 1 || conflictCount != 1 {
		t.Fatalf("expected 1 success and 1 ErrConflict, got ok=%d conflict=%d errs=%v", okCount, conflictCount, errs)
	}
	if launcher.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 swarm launch, got %d", launcher.calls.Load())
	}
	if metrics.getAction(ActionTypeSwarm) != 1 {
		t.Fatalf("expected swarm action metric=1, got %d", metrics.getAction(ActionTypeSwarm))
	}

	updated, err := svc.Store().GetFinding(context.Background(), f.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status != StatusActioned || updated.ActionRef == nil || updated.ActionRef.SwarmID != "swarm-fix" {
		t.Fatalf("unexpected updated finding: %+v", updated)
	}
}

func TestActionIssuePreviewAndConcurrentCreate(t *testing.T) {
	installFakeGH(t, `
if [ "$1" = "issue" ] && [ "$2" = "list" ]; then
  echo '[{"number":12,"title":"Existing issue","url":"https://github.com/org/repo/issues/12"}]'
  exit 0
fi
if [ "$1" = "issue" ] && [ "$2" = "create" ]; then
  sleep 0.1
  echo 'https://github.com/org/repo/issues/99'
  exit 0
fi
exit 1
`)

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
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	projDir := t.TempDir()
	f, err := svc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		Title:   "Bug title",
		Note:    "Bug detail",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Preview must not claim the finding.
	prev, err := svc.ActionIssue(context.Background(), f.ID, IssueActionRequest{Preview: true})
	if err != nil {
		t.Fatal(err)
	}
	if !prev.Preview || len(prev.SimilarIssues) != 1 || prev.SimilarIssues[0].Number != 12 {
		t.Fatalf("unexpected issue preview: %+v", prev)
	}
	afterPrev, err := svc.Store().GetFinding(context.Background(), f.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterPrev.Status != StatusOpen {
		t.Fatalf("preview mutated finding status to %q", afterPrev.Status)
	}

	// Concurrent create: exactly one succeeds, one gets ErrConflict.
	var wg sync.WaitGroup
	errs := make([]error, 2)
	results := make([]ActionResult, 2)
	for i := range 2 {
		wg.Go(func() {
			results[i], errs[i] = svc.ActionIssue(context.Background(), f.ID, IssueActionRequest{Preview: false})
		})
	}
	wg.Wait()

	var okCount, conflictCount int
	var url string
	for i, err := range errs {
		switch {
		case err == nil:
			okCount++
			url = results[i].Ref.IssueURL
		case errors.Is(err, ErrConflict):
			conflictCount++
		default:
			t.Fatalf("unexpected issue error: %v", err)
		}
	}
	if okCount != 1 || conflictCount != 1 || url != "https://github.com/org/repo/issues/99" {
		t.Fatalf("unexpected concurrent issue result: ok=%d conflict=%d url=%q errs=%v", okCount, conflictCount, url, errs)
	}
}

func TestActionSkillGuardsPreviewAndOverwrite(t *testing.T) {
	t.Parallel()
	projDir := t.TempDir()
	svc, err := NewService(Config{
		DBPath:          filepath.Join(t.TempDir(), "findings.db"),
		AppHome:         t.TempDir(),
		SkillValidator:  fakeSkillValidator{},
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	f, err := svc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		Title:   "Run zig build",
		Note:    "Always run zig build --summary failures",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Traversal / invalid names rejected.
	for _, bad := range []string{"../evil", "a/b", "UPPER", "-lead"} {
		if _, err := svc.ActionSkill(context.Background(), f.ID, SkillActionRequest{Name: bad}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("name %q: expected ErrInvalidInput, got %v", bad, err)
		}
	}

	// Preview writes zero files and does not claim.
	prev, err := svc.ActionSkill(context.Background(), f.ID, SkillActionRequest{Preview: true, Name: "zig-build"})
	if err != nil {
		t.Fatal(err)
	}
	if !prev.Preview || !strings.Contains(prev.Content, "name: zig-build") {
		t.Fatalf("unexpected skill preview: %+v", prev)
	}
	if _, err := os.Stat(filepath.Join(projDir, ".deepai", "skills", "zig-build", "SKILL.md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preview must not create SKILL.md, stat err=%v", err)
	}

	// Validator rejection blocks write and leaves finding open.
	badSvc, err := NewService(Config{
		DBPath:          filepath.Join(t.TempDir(), "bad.db"),
		AppHome:         t.TempDir(),
		SkillValidator:  fakeSkillValidator{err: errors.New("dynamic shell forbidden")},
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = badSvc.Close(context.Background()) })
	fBad, err := badSvc.AddManualNote(context.Background(), ManualNoteRequest{
		WorkDir: projDir,
		Title:   "Bad skill",
		Note:    "Bad content",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badSvc.ActionSkill(context.Background(), fBad.ID, SkillActionRequest{Name: "bad-skill"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected validator ErrInvalidInput, got %v", err)
	}
	if cur, _ := badSvc.Store().GetFinding(context.Background(), fBad.ID); cur.Status != StatusOpen {
		t.Fatalf("validator rejection must keep finding open, got %q", cur.Status)
	}

	// Existing file returns ErrSkillExists when Overwrite is false and leaves finding open.
	target := filepath.Join(projDir, ".deepai", "skills", "existing-skill", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ActionSkill(context.Background(), f.ID, SkillActionRequest{Name: "existing-skill"}); !errors.Is(err, ErrSkillExists) {
		t.Fatalf("expected ErrSkillExists, got %v", err)
	}
	if cur, _ := svc.Store().GetFinding(context.Background(), f.ID); cur.Status != StatusOpen {
		t.Fatalf("ErrSkillExists must keep finding open, got %q", cur.Status)
	}

	// Overwrite succeeds and marks finding actioned.
	res, err := svc.ActionSkill(context.Background(), f.ID, SkillActionRequest{Name: "existing-skill", Overwrite: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Finding.Status != StatusActioned {
		t.Fatalf("expected actioned status, got %q", res.Finding.Status)
	}
	raw, err := os.ReadFile(target)
	if err != nil || !strings.Contains(string(raw), "zig build --summary failures") {
		t.Fatalf("unexpected written SKILL.md: err=%v body=%q", err, raw)
	}
}
