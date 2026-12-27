package findings

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func initGitRepo(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "README.md")
	runGit(t, dir, "commit", "-m", "init")
	return runGit(t, dir, "rev-parse", "HEAD")
}

func TestStoreWALConcurrentReadsAndWrites(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "findings.db")
	st1, err := OpenStore(dbPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st1.Close() })

	st2, err := OpenStore(dbPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })

	var mode string
	if err := st1.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(mode, "wal") {
		t.Fatalf("expected WAL journal_mode, got %q", mode)
	}
	var fk int
	if err := st1.db.QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil {
		t.Fatal(err)
	}
	if fk != 1 {
		t.Fatalf("expected foreign_keys=1, got %d", fk)
	}

	projDir := t.TempDir()
	ctx := context.Background()
	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for i := range 8 {
		wg.Go(func() {
			for j := range 10 {
				f := Finding{
					ProjectDir: projDir,
					Source:     SourceManual,
					Plane:      PlaneManual,
					SignalKind: SignalManualNote,
					Axis:       AxisProjectDomain,
					TargetHint: TargetCodeOrIssue,
					Title:      fmt.Sprintf("w%d-%d", i, j),
					Detail:     "concurrent write test",
				}
				st := st1
				if i%2 == 1 {
					st = st2
				}
				if err := st.InsertFinding(ctx, &f); err != nil {
					errCh <- err
					return
				}
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 15 {
				if _, err := st2.ListFindings(ctx, ListOptions{WorkDir: projDir, Status: "all", Limit: 100}); err != nil {
					errCh <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent WAL error: %v", err)
	}

	got, err := st1.ListFindings(ctx, ListOptions{WorkDir: projDir, Status: "all", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 80 {
		t.Fatalf("expected 80 findings, got %d", len(got))
	}
}

func TestResolveProjectDirAndWorktree(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	repoDir := filepath.Join(t.TempDir(), "my-repo")
	head := initGitRepo(t, repoDir)
	canonRepo := canonicalPath(repoDir)

	// Workflow-style .worktrees/<name> suffix stripping.
	wfWorktree := filepath.Join(repoDir, ".worktrees", "run-123", "sub")
	if got := ResolveProjectDir(wfWorktree); got != canonRepo {
		t.Fatalf(".worktrees strip: got %q, want %q", got, canonRepo)
	}

	// Managed ~/.deepai/deck/worktrees/... reverse resolution via git common-dir.
	deckHome := filepath.Join(home, ".deepai", "deck")
	wtPath := filepath.Join(deckHome, "worktrees", "swarm-1", "worker-a")
	if err := os.MkdirAll(filepath.Dir(wtPath), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "worktree", "add", "--detach", wtPath, head)
	t.Cleanup(func() {
		cmd := exec.Command("git", "-C", repoDir, "worktree", "remove", "--force", wtPath)
		_ = cmd.Run()
	})

	if got := ResolveProjectDir(wtPath); got != canonRepo {
		t.Fatalf("worktree reverse resolve: got %q, want %q", got, canonRepo)
	}

	// GitSnapshot clean vs dirty and cache.
	st, err := OpenStore(filepath.Join(t.TempDir(), "findings.db"), deckHome)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	gotHead, gotDirty := st.GitSnapshot(context.Background(), canonRepo)
	if gotHead != head {
		t.Fatalf("git head: got %q, want %q", gotHead, head)
	}
	if gotDirty == nil || *gotDirty {
		t.Fatalf("expected clean git status, got %v", gotDirty)
	}

	// Mutate README and verify cache still serves clean within 5s TTL, while non-git dir returns empty/nil.
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("modified\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, cachedDirty := st.GitSnapshot(context.Background(), canonRepo)
	if cachedDirty == nil || *cachedDirty {
		t.Fatalf("expected cached clean git status, got %v", cachedDirty)
	}
	if h, d := st.GitSnapshot(context.Background(), t.TempDir()); h != "" || d != nil {
		t.Fatalf("non-git dir expected empty/nil, got %q/%v", h, d)
	}

	// ProjectID determinism and format.
	pid := ProjectID(canonRepo)
	if !strings.HasPrefix(pid, "my-repo-") || len(pid) != len("my-repo-")+8 {
		t.Fatalf("unexpected ProjectID %q", pid)
	}
}

func TestUpsertHardSignalDedupDismissAndNextDayReopen(t *testing.T) {
	t.Parallel()
	st, err := OpenStore(filepath.Join(t.TempDir(), "findings.db"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	projDir := t.TempDir()
	day1 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

	makeFinding := func(head string) *Finding {
		return &Finding{
			ProjectDir: projDir,
			Source:     SourceHardSignal,
			Plane:      PlaneChat,
			SignalKind: SignalRepeatedToolFailure,
			Axis:       AxisProjectDomain,
			TargetHint: TargetCodeOrIssue,
			Title:      "Repeated bash failure",
			Detail:     "bash failed 3 times",
			GitHead:    head,
		}
	}

	id1, suppressed, err := st.UpsertHardSignal(ctx, makeFinding("aaa"), "bash:hash1", day1)
	if err != nil || suppressed {
		t.Fatalf("first insert: id=%q suppressed=%v err=%v", id1, suppressed, err)
	}

	id2, suppressed, err := st.UpsertHardSignal(ctx, makeFinding("bbb"), "bash:hash1", day1.Add(time.Hour))
	if err != nil || suppressed || id2 != id1 {
		t.Fatalf("same-day open dedup: id2=%q want=%q suppressed=%v err=%v", id2, id1, suppressed, err)
	}
	f, err := st.GetFinding(ctx, id1)
	if err != nil {
		t.Fatal(err)
	}
	if f.OccurrenceCount != 2 || f.GitHead != "bbb" {
		t.Fatalf("expected occurrence_count=2 git_head=bbb, got %d %q", f.OccurrenceCount, f.GitHead)
	}

	// Dismiss today -> subsequent same-day occurrence is suppressed and increments dismissed row.
	if _, err := st.UpdateStatus(ctx, id1, StatusDismissed, "known flaky", day1.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	id3, suppressed, err := st.UpsertHardSignal(ctx, makeFinding("ccc"), "bash:hash1", day1.Add(3*time.Hour))
	if err != nil || !suppressed || id3 != id1 {
		t.Fatalf("dismissed suppression: id3=%q want=%q suppressed=%v err=%v", id3, id1, suppressed, err)
	}
	openToday, err := st.ListFindings(ctx, ListOptions{WorkDir: projDir, Status: StatusOpen})
	if err != nil {
		t.Fatal(err)
	}
	if len(openToday) != 0 {
		t.Fatalf("expected 0 open findings same day after dismiss, got %d", len(openToday))
	}
	dismissed, err := st.GetFinding(ctx, id1)
	if err != nil {
		t.Fatal(err)
	}
	if dismissed.OccurrenceCount != 3 || dismissed.DismissReason != "known flaky" {
		t.Fatalf("unexpected dismissed finding: %+v", dismissed)
	}

	// Next UTC day -> new open row is created.
	day2 := day1.Add(24 * time.Hour)
	id4, suppressed, err := st.UpsertHardSignal(ctx, makeFinding("ddd"), "bash:hash1", day2)
	if err != nil || suppressed || id4 == id1 {
		t.Fatalf("next-day reopen: id4=%q suppressed=%v err=%v", id4, suppressed, err)
	}

	// Disallowed status reset from dismissed -> open returns ErrConflict.
	if _, err := st.UpdateStatus(ctx, id1, StatusOpen, "", day2); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict resetting dismissed->open, got %v", err)
	}

	// ListProjects counts open and dismissed accurately.
	projects, err := st.ListProjects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(projects) != 1 || projects[0].OpenCount != 1 || projects[0].ActionCounts[ActionTypeDismissed] != 1 {
		t.Fatalf("unexpected projects summary: %+v", projects)
	}
}
