package findings

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type stubTriageAnalyzer struct {
	fn    func(ctx context.Context, in TriageInput) (TriageProposal, error)
	calls int
}

func (s *stubTriageAnalyzer) Analyze(ctx context.Context, in TriageInput) (TriageProposal, error) {
	s.calls++
	return s.fn(ctx, in)
}

func newTestFindingsService(t *testing.T, analyzer TriageAnalyzer) (*Service, string) {
	t.Helper()
	deckHome := t.TempDir()
	dbPath := filepath.Join(deckHome, "findings.db")
	svc, err := NewService(Config{
		DBPath:          dbPath,
		AppHome:         deckHome,
		TriageAnalyzer:  analyzer,
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close(context.Background()) })
	return svc, deckHome
}

func seedFinding(t *testing.T, st *Store, dir, axis, title string, createdAt time.Time) Finding {
	t.Helper()
	f := Finding{
		ProjectDir: dir,
		Source:     SourceManual,
		Plane:      PlaneManual,
		SignalKind: SignalManualNote,
		Axis:       axis,
		TargetHint: TargetCodeOrIssue,
		Title:      title,
		Detail:     "detail for " + title,
		CreatedAt:  createdAt,
		UpdatedAt:  createdAt,
	}
	if err := st.InsertFinding(context.Background(), &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestTriageLeaseConcurrencyAndOwnership(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, _ := newTestFindingsService(t, nil)
	projDir := t.TempDir()
	projID, err := svc.Store().UpsertProject(ctx, projDir, "", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.Store().AcquireTriageLease(ctx, projID, "owner-1", 2*time.Second); err != nil {
		t.Fatalf("acquire owner-1: %v", err)
	}
	if err := svc.Store().AcquireTriageLease(ctx, projID, "owner-2", 2*time.Second); !errors.Is(err, ErrTriageBusy) {
		t.Fatalf("expected ErrTriageBusy for owner-2, got %v", err)
	}
	if err := svc.Store().ReleaseTriageLease(ctx, projID, "owner-2"); err != nil {
		t.Fatalf("wrong owner release: %v", err)
	}
	if err := svc.Store().AcquireTriageLease(ctx, projID, "owner-2", 2*time.Second); !errors.Is(err, ErrTriageBusy) {
		t.Fatalf("wrong owner release should not clear owner-1 lease, got %v", err)
	}
	if err := svc.Store().ReleaseTriageLease(ctx, projID, "owner-1"); err != nil {
		t.Fatalf("owner-1 release: %v", err)
	}
	if err := svc.Store().AcquireTriageLease(ctx, projID, "owner-2", 50*time.Millisecond); err != nil {
		t.Fatalf("acquire owner-2 after release: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := svc.Store().AcquireTriageLease(ctx, projID, "owner-3", 2*time.Second); err != nil {
		t.Fatalf("expected takeover after expiry, got %v", err)
	}
}

func TestTriageHeartbeatAndStolenLeaseCAS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Heartbeat keeps a short-TTL lease alive across a slow analysis.
	var sawDisableFindings bool
	keepAlive := &stubTriageAnalyzer{
		fn: func(actx context.Context, in TriageInput) (TriageProposal, error) {
			sawDisableFindings = DisableFindingsFromContext(actx)
			time.Sleep(240 * time.Millisecond)
			cid := "cls_alive"
			return TriageProposal{
				SummaryMD: "alive ok",
				Clusters:  []Cluster{{ID: cid, Title: "alive", Axis: AxisProjectDomain, Status: ClusterStatusActive}},
				Findings:  []Finding{{ID: in.Open[0].ID, ClusterID: cid}},
			}, nil
		},
	}
	svc1, _ := newTestFindingsService(t, keepAlive)
	repo1 := t.TempDir()
	initGitRepo(t, repo1)
	f1 := seedFinding(t, svc1.Store(), repo1, AxisProjectDomain, "bug 1", time.Now().UTC())

	res, err := svc1.RunTriage(ctx, TriageRequest{WorkDir: repo1, OwnerID: "hb-owner", LeaseTTL: 90 * time.Millisecond})
	if err != nil {
		t.Fatalf("heartbeat triage failed: %v", err)
	}
	if !sawDisableFindings {
		t.Fatal("expected DisableFindings=true in TriageAnalyzer context")
	}
	if res.Run.Status != TriageStatusOK || res.Run.FindingCount != 1 {
		t.Fatalf("unexpected run: %+v", res.Run)
	}
	gotF1, err := svc1.Store().GetFinding(ctx, f1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotF1.ClusterID != "cls_alive" {
		t.Fatalf("expected cluster cls_alive, got %q", gotF1.ClusterID)
	}

	// Simulated stolen/expired lease fails commit CAS with zero DB corruption.
	repo2 := t.TempDir()
	initGitRepo(t, repo2)
	var stolenSvc *Service
	projID2 := ProjectID(ResolveProjectDir(repo2))
	steal := &stubTriageAnalyzer{
		fn: func(actx context.Context, in TriageInput) (TriageProposal, error) {
			futureMs := time.Now().UTC().Add(time.Minute).UnixMilli()
			if _, err := stolenSvc.Store().db.ExecContext(actx,
				`UPDATE triage_leases SET owner_id = 'new-owner', expires_at = ? WHERE project_id = ?`,
				futureMs, projID2); err != nil {
				t.Fatalf("simulate steal: %v", err)
			}
			return TriageProposal{
				SummaryMD: "stale commit must fail",
				Clusters:  []Cluster{{ID: "cls_stale", Title: "stale", Axis: AxisProjectDomain, Status: ClusterStatusActive}},
				Findings:  []Finding{{ID: in.Open[0].ID, ClusterID: "cls_stale", Status: StatusDismissed, DismissReason: "bad"}},
			}, nil
		},
	}
	stolenSvc, _ = newTestFindingsService(t, steal)
	f2 := seedFinding(t, stolenSvc.Store(), repo2, AxisProjectDomain, "bug 2", time.Now().UTC())

	_, err = stolenSvc.RunTriage(ctx, TriageRequest{WorkDir: repo2, OwnerID: "old-owner", LeaseTTL: 5 * time.Second})
	if !errors.Is(err, ErrTriageBusy) {
		t.Fatalf("expected ErrTriageBusy on stolen lease CAS, got %v", err)
	}
	runs, err := stolenSvc.Store().ListTriageRuns(ctx, repo2, 10)
	if err != nil || len(runs) != 0 {
		t.Fatalf("expected 0 triage_runs after CAS failure, got len=%d err=%v", len(runs), err)
	}
	clusters, err := stolenSvc.Store().ListClusters(ctx, repo2)
	if err != nil || len(clusters) != 0 {
		t.Fatalf("expected 0 clusters after CAS failure, got len=%d err=%v", len(clusters), err)
	}
	gotF2, err := stolenSvc.Store().GetFinding(ctx, f2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotF2.Status != StatusOpen || gotF2.ClusterID != "" {
		t.Fatalf("finding mutated despite CAS failure: %+v", gotF2)
	}
	var currentOwner string
	if err := stolenSvc.Store().db.QueryRowContext(ctx, `SELECT owner_id FROM triage_leases WHERE project_id = ?`, projID2).Scan(&currentOwner); err != nil {
		t.Fatalf("read lease after CAS failure: %v", err)
	}
	if currentOwner != "new-owner" {
		t.Fatalf("expected new-owner lease untouched, got %q", currentOwner)
	}

	// Verify simulated expired lease (same owner_id) also fails commit CAS with zero DB corruption.
	repo3 := t.TempDir()
	initGitRepo(t, repo3)
	var expSvc *Service
	projID3 := ProjectID(ResolveProjectDir(repo3))
	expire := &stubTriageAnalyzer{
		fn: func(actx context.Context, in TriageInput) (TriageProposal, error) {
			pastMs := time.Now().UTC().Add(-time.Second).UnixMilli()
			if _, err := expSvc.Store().db.ExecContext(actx,
				`UPDATE triage_leases SET expires_at = ? WHERE project_id = ?`,
				pastMs, projID3); err != nil {
				t.Fatalf("simulate expire: %v", err)
			}
			return TriageProposal{
				SummaryMD: "expired commit must fail",
				Clusters:  []Cluster{{ID: "cls_exp", Title: "exp", Axis: AxisProjectDomain, Status: ClusterStatusActive}},
				Findings:  []Finding{{ID: in.Open[0].ID, ClusterID: "cls_exp"}},
			}, nil
		},
	}
	expSvc, _ = newTestFindingsService(t, expire)
	f3 := seedFinding(t, expSvc.Store(), repo3, AxisProjectDomain, "bug 3", time.Now().UTC())

	_, err = expSvc.RunTriage(ctx, TriageRequest{WorkDir: repo3, OwnerID: "exp-owner", LeaseTTL: 5 * time.Second})
	if !errors.Is(err, ErrTriageBusy) {
		t.Fatalf("expected ErrTriageBusy on expired lease CAS, got %v", err)
	}
	if runs, err := expSvc.Store().ListTriageRuns(ctx, repo3, 10); err != nil || len(runs) != 0 {
		t.Fatalf("expected 0 triage_runs after expired CAS failure, got len=%d err=%v", len(runs), err)
	}
	if gotF3, err := expSvc.Store().GetFinding(ctx, f3.ID); err != nil || gotF3.ClusterID != "" {
		t.Fatalf("expected finding unchanged after expired CAS failure, got %+v err=%v", gotF3, err)
	}
}

func TestTriageNonGitAndUnbornHeadDisableAutoResolve(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name string
		prep func(t *testing.T) string
	}{
		{
			name: "non-git",
			prep: func(t *testing.T) string { return t.TempDir() },
		},
		{
			name: "unborn-head",
			prep: func(t *testing.T) string {
				d := t.TempDir()
				runGit(t, d, "init", "-b", "main")
				return d
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := tc.prep(t)
			canon := ResolveProjectDir(dir)
			var gotIn TriageInput
			analyzer := &stubTriageAnalyzer{
				fn: func(_ context.Context, in TriageInput) (TriageProposal, error) {
					gotIn = in
					return TriageProposal{
						SummaryMD: "attempt auto resolve",
						Clusters: []Cluster{{
							ID:     "cls_try_resolve",
							Title:  "try",
							Axis:   AxisProjectDomain,
							Status: ClusterStatusResolvedUpstream,
						}},
						Findings:           []Finding{{ID: in.Open[0].ID, ClusterID: "cls_try_resolve"}},
						ResolvedClusterIDs: []string{"cls_try_resolve"},
					}, nil
				},
			}
			svc, _ := newTestFindingsService(t, analyzer)
			f := seedFinding(t, svc.Store(), dir, AxisProjectDomain, "issue", time.Now().UTC())

			res, err := svc.RunTriage(ctx, TriageRequest{WorkDir: dir})
			if err != nil {
				t.Fatalf("RunTriage failed: %v", err)
			}
			if gotIn.CanResolveUpstream || res.CanResolveUpstream {
				t.Fatalf("expected CanResolveUpstream=false for %s", tc.name)
			}
			if gotIn.ViewDir != canon {
				t.Fatalf("expected ViewDir=%q, got %q", canon, gotIn.ViewDir)
			}
			if gotIn.TargetHead != "" {
				t.Fatalf("expected empty TargetHead, got %q", gotIn.TargetHead)
			}
			clusters, err := svc.Store().ListClusters(ctx, dir)
			if err != nil || len(clusters) != 1 {
				t.Fatalf("expected 1 cluster, got %+v err=%v", clusters, err)
			}
			if clusters[0].Status != ClusterStatusActive {
				t.Fatalf("expected active cluster (auto-resolve disabled), got %q", clusters[0].Status)
			}
			gotF, err := svc.Store().GetFinding(ctx, f.ID)
			if err != nil {
				t.Fatal(err)
			}
			if gotF.Status != StatusOpen {
				t.Fatalf("expected finding to stay open, got %q", gotF.Status)
			}
		})
	}
}

func TestTriagePrunesStaleWorktreeLeftover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := t.TempDir()
	head := initGitRepo(t, repo)
	projID := ProjectID(ResolveProjectDir(repo))

	var inspectedView string
	analyzer := &stubTriageAnalyzer{
		fn: func(_ context.Context, in TriageInput) (TriageProposal, error) {
			inspectedView = in.ViewDir
			if _, err := os.Stat(filepath.Join(in.ViewDir, "junk-leftover")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected junk-leftover cleaned before checkout, stat err=%v", err)
			}
			data, err := os.ReadFile(filepath.Join(in.ViewDir, "README.md"))
			if err != nil || string(data) != "hello\n" {
				t.Fatalf("expected README.md from HEAD, got %q err=%v", string(data), err)
			}
			return TriageProposal{SummaryMD: "clean view"}, nil
		},
	}
	svc, deckHome := newTestFindingsService(t, analyzer)
	viewDir := filepath.Join(canonicalPath(deckHome), "tmp", "triage-"+projID+"-stale-own")
	if err := os.MkdirAll(filepath.Dir(viewDir), 0o700); err != nil {
		t.Fatal(err)
	}
	// Create a real git worktree then simulate SIGKILL by leaving a stale dir + broken admin metadata.
	runGit(t, repo, "worktree", "add", "--detach", viewDir, head)
	if err := os.RemoveAll(viewDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(viewDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(viewDir, "junk-leftover"), []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}

	seedFinding(t, svc.Store(), repo, AxisProjectDomain, "bug", time.Now().UTC())
	if _, err := svc.RunTriage(ctx, TriageRequest{WorkDir: repo, OwnerID: "stale-own"}); err != nil {
		t.Fatalf("RunTriage with stale worktree failed: %v", err)
	}
	if inspectedView != viewDir {
		t.Fatalf("expected inspected view %q, got %q", viewDir, inspectedView)
	}
	if _, err := os.Stat(viewDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected viewDir removed after triage, err=%v", err)
	}
}

func TestTriageDirtyWorkdirDoesNotAutoResolveUntilCommitted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := t.TempDir()
	head1 := initGitRepo(t, repo)

	readmePath := filepath.Join(repo, "README.md")
	if err := os.WriteFile(readmePath, []byte("uncommitted fix\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var dirtySeen []string
	analyzer := &stubTriageAnalyzer{
		fn: func(_ context.Context, in TriageInput) (TriageProposal, error) {
			dirtySeen = in.DirtyFiles
			data, err := os.ReadFile(filepath.Join(in.ViewDir, "README.md"))
			if err != nil {
				return TriageProposal{}, err
			}
			fixed := strings.Contains(string(data), "fix")
			var prop TriageProposal
			if len(in.ActiveClusters) == 0 {
				status := ClusterStatusActive
				if fixed {
					status = ClusterStatusResolvedUpstream
				}
				cid := "cls_readme"
				prop.Clusters = []Cluster{{ID: cid, Title: "fix readme", Axis: AxisProjectDomain, Status: status}}
				prop.Findings = []Finding{{ID: in.Open[0].ID, ClusterID: cid}}
				if fixed {
					prop.ResolvedClusterIDs = []string{cid}
				}
				prop.SummaryMD = "initial check"
				return prop, nil
			}
			if fixed {
				prop.ResolvedClusterIDs = []string{in.ActiveClusters[0].ID}
				prop.SummaryMD = "verified fixed at new HEAD"
			}
			return prop, nil
		},
	}

	svc, _ := newTestFindingsService(t, analyzer)
	f := seedFinding(t, svc.Store(), repo, AxisProjectDomain, "fix readme", time.Now().UTC())

	// First triage sees dirtyFiles info, but detached view still has "hello\n" (uncommitted edit ignored).
	res1, err := svc.RunTriage(ctx, TriageRequest{WorkDir: repo})
	if err != nil {
		t.Fatalf("first triage failed: %v", err)
	}
	if res1.TargetHead != head1 {
		t.Fatalf("expected target head %s, got %s", head1, res1.TargetHead)
	}
	if len(dirtySeen) != 1 || dirtySeen[0] != "README.md" {
		t.Fatalf("expected DirtyFiles=[README.md], got %v", dirtySeen)
	}
	gotF, _ := svc.Store().GetFinding(ctx, f.ID)
	if gotF.Status != StatusOpen {
		t.Fatalf("uncommitted local fix must not resolve finding, got %q", gotF.Status)
	}

	// Zero new findings and same HEAD => clean no-op without calling analyzer.
	callsBefore := analyzer.calls
	noopRes, err := svc.RunTriage(ctx, TriageRequest{WorkDir: repo})
	if err != nil {
		t.Fatalf("noop triage failed: %v", err)
	}
	if !noopRes.NoOp || analyzer.calls != callsBefore {
		t.Fatalf("expected no-op without calling analyzer, got noop=%v calls=%d->%d", noopRes.NoOp, callsBefore, analyzer.calls)
	}

	// Commit the fix => next triage re-verifies active cluster with zero new findings and resolves it.
	runGit(t, repo, "add", "README.md")
	runGit(t, repo, "commit", "-m", "fix readme")
	head2 := runGit(t, repo, "rev-parse", "HEAD")

	res2, err := svc.RunTriage(ctx, TriageRequest{WorkDir: repo})
	if err != nil {
		t.Fatalf("second triage failed: %v", err)
	}
	if res2.NoOp || res2.TargetHead != head2 {
		t.Fatalf("expected re-verification at head %s, got %+v", head2, res2)
	}
	if res2.Run.ResolvedCount != 1 {
		t.Fatalf("expected resolved_count=1, got %d", res2.Run.ResolvedCount)
	}
	clusters, err := svc.Store().ListClusters(ctx, repo)
	if err != nil || len(clusters) != 1 || clusters[0].Status != ClusterStatusResolvedUpstream {
		t.Fatalf("expected resolved_upstream cluster, got %+v err=%v", clusters, err)
	}
	gotF, _ = svc.Store().GetFinding(ctx, f.ID)
	if gotF.Status != StatusResolved {
		t.Fatalf("expected finding resolved after commit, got %q", gotF.Status)
	}
	runs, err := svc.Store().ListTriageRuns(ctx, repo, 10)
	if err != nil || len(runs) != 2 || runs[0].TargetHead != head2 {
		t.Fatalf("unexpected triage runs: %+v err=%v", runs, err)
	}
}

func TestTriageDryRunPerformsZeroDBWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := t.TempDir()
	initGitRepo(t, repo)

	analyzer := &stubTriageAnalyzer{
		fn: func(_ context.Context, in TriageInput) (TriageProposal, error) {
			return TriageProposal{
				SummaryMD: "dry-run preview",
				Clusters:  []Cluster{{ID: "cls_dry", Title: "dry", Axis: AxisProjectDomain, Status: ClusterStatusResolvedUpstream}},
				Findings:  []Finding{{ID: in.Open[0].ID, ClusterID: "cls_dry"}},
			}, nil
		},
	}
	svc, deckHome := newTestFindingsService(t, analyzer)
	f := seedFinding(t, svc.Store(), repo, AxisProjectDomain, "bug", time.Now().UTC())
	projID := ProjectID(ResolveProjectDir(repo))
	beforeProj, err := svc.Store().getProjectByID(ctx, projID)
	if err != nil {
		t.Fatal(err)
	}

	res, err := svc.RunTriage(ctx, TriageRequest{WorkDir: repo, DryRun: true})
	if err != nil {
		t.Fatalf("dry-run failed: %v", err)
	}
	if !res.DryRun || res.Run.SummaryMD != "dry-run preview" || res.Run.ResolvedCount != 1 {
		t.Fatalf("unexpected dry-run result: %+v", res)
	}
	afterProj, err := svc.Store().getProjectByID(ctx, projID)
	if err != nil {
		t.Fatal(err)
	}
	if afterProj.LastGitHead != beforeProj.LastGitHead || !afterProj.UpdatedAt.Equal(beforeProj.UpdatedAt) {
		t.Fatalf("dry-run mutated project row: before=%+v after=%+v", beforeProj, afterProj)
	}
	matches, _ := filepath.Glob(filepath.Join(canonicalPath(deckHome), "tmp", "triage-"+projID+"*"))
	if len(matches) != 0 {
		t.Fatalf("expected dry-run viewDir removed, found=%v", matches)
	}
	runs, err := svc.Store().ListTriageRuns(ctx, repo, 10)
	if err != nil || len(runs) != 0 {
		t.Fatalf("dry-run wrote triage_runs: %+v err=%v", runs, err)
	}
	clusters, err := svc.Store().ListClusters(ctx, repo)
	if err != nil || len(clusters) != 0 {
		t.Fatalf("dry-run wrote clusters: %+v err=%v", clusters, err)
	}
	gotF, _ := svc.Store().GetFinding(ctx, f.ID)
	if gotF.Status != StatusOpen || gotF.ClusterID != "" {
		t.Fatalf("dry-run mutated finding: %+v", gotF)
	}
	var leases int
	if err := svc.Store().db.QueryRowContext(ctx, `SELECT COUNT(*) FROM triage_leases`).Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("expected 0 leases left after dry-run, got %d err=%v", leases, err)
	}
}

func TestTriageDefaultAnalyzerGroupsWithoutAutoResolve(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	svc, _ := newTestFindingsService(t, nil)
	seedFinding(t, svc.Store(), dir, AxisProjectDomain, "a", time.Now().UTC())
	seedFinding(t, svc.Store(), dir, AxisProjectDomain, "b", time.Now().UTC())

	res, err := svc.RunTriage(ctx, TriageRequest{WorkDir: dir})
	if err != nil {
		t.Fatalf("default triage failed: %v", err)
	}
	if len(res.Clusters) != 1 || res.Clusters[0].Status != ClusterStatusActive {
		t.Fatalf("expected 1 active cluster, got %+v", res.Clusters)
	}
	if res.Run.ResolvedCount != 0 {
		t.Fatalf("expected 0 resolved, got %d", res.Run.ResolvedCount)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestExportInvariantsIdempotentAndAtomicOnWriteError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, _ := newTestFindingsService(t, nil)
	dir := t.TempDir()
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

	seedFinding(t, svc.Store(), dir, AxisProjectDomain, "domain bug", t0)
	inv1 := seedFinding(t, svc.Store(), dir, AxisAgentInvariant, "inv 1", t0.Add(time.Second))
	inv2 := seedFinding(t, svc.Store(), dir, AxisAgentInvariant, "inv 2", t0.Add(2*time.Second))

	if n, err := svc.Store().ExportInvariants(ctx, failWriter{}); err == nil || n != 0 {
		t.Fatalf("expected write error with n=0, got n=%d err=%v", n, err)
	}

	var buf bytes.Buffer
	n, err := svc.Store().ExportInvariants(ctx, &buf)
	if err != nil || n != 2 {
		t.Fatalf("expected export count=2, got n=%d err=%v", n, err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines, got %d: %s", len(lines), buf.String())
	}
	var got1, got2 Finding
	if err := json.Unmarshal([]byte(lines[0]), &got1); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &got2); err != nil {
		t.Fatal(err)
	}
	if got1.ID != inv1.ID || got2.ID != inv2.ID {
		t.Fatalf("expected chronological order [%s, %s], got [%s, %s]", inv1.ID, inv2.ID, got1.ID, got2.ID)
	}

	buf.Reset()
	n2, err := svc.Store().ExportInvariants(ctx, &buf)
	if err != nil || n2 != 0 || buf.Len() != 0 {
		t.Fatalf("expected idempotent second export=0, got n=%d len=%d err=%v", n2, buf.Len(), err)
	}
}
