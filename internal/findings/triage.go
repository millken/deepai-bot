package findings

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultTriageLeaseTTL = 5 * time.Minute
	triageGitTimeout      = 10 * time.Second
)

// TriageRequest configures a lightweight offline triage run over one project.
type TriageRequest struct {
	WorkDir  string        `json:"work_dir"`
	DryRun   bool          `json:"dry_run,omitempty"`
	Force    bool          `json:"force,omitempty"`
	OwnerID  string        `json:"owner_id,omitempty"`
	LeaseTTL time.Duration `json:"lease_ttl,omitempty"`
}

// TriageResult describes the outcome (or dry-run preview) of a triage run.
type TriageResult struct {
	NoOp               bool      `json:"no_op,omitempty"`
	DryRun             bool      `json:"dry_run,omitempty"`
	Run                TriageRun `json:"run"`
	Clusters           []Cluster `json:"clusters,omitempty"`
	Findings           []Finding `json:"findings,omitempty"`
	TargetHead         string    `json:"target_head,omitempty"`
	CanResolveUpstream bool      `json:"can_resolve_upstream"`
	DirtyFiles         []string  `json:"dirty_files,omitempty"`
}

// AcquireTriageLease claims the per-project triage lease inside BEGIN IMMEDIATE.
// It succeeds when no lease exists or the current lease has expired; otherwise ErrTriageBusy is returned.
func (s *Store) AcquireTriageLease(ctx context.Context, projectID, ownerID string, ttl time.Duration) error {
	projectID = strings.TrimSpace(projectID)
	ownerID = strings.TrimSpace(ownerID)
	if projectID == "" || ownerID == "" {
		return fmt.Errorf("%w: project_id and owner_id are required", ErrInvalidInput)
	}
	if ttl <= 0 {
		ttl = defaultTriageLeaseTTL
	}
	nowMs := time.Now().UTC().UnixMilli()
	expiresMs := nowMs + max(ttl.Milliseconds(), 1)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO triage_leases (project_id, owner_id, expires_at)
		VALUES (?, ?, ?)
		ON CONFLICT(project_id) DO UPDATE SET
			owner_id = excluded.owner_id,
			expires_at = excluded.expires_at
		WHERE triage_leases.expires_at <= ?`,
		projectID, ownerID, expiresMs, nowMs)
	if err != nil {
		return fmt.Errorf("acquire triage lease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("acquire triage lease rows: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("%w: project %s", ErrTriageBusy, projectID)
	}
	return tx.Commit()
}

// RenewTriageLease extends expires_at only while ownerID still holds an unexpired lease.
func (s *Store) RenewTriageLease(ctx context.Context, projectID, ownerID string, ttl time.Duration) error {
	projectID = strings.TrimSpace(projectID)
	ownerID = strings.TrimSpace(ownerID)
	if projectID == "" || ownerID == "" {
		return fmt.Errorf("%w: project_id and owner_id are required", ErrInvalidInput)
	}
	if ttl <= 0 {
		ttl = defaultTriageLeaseTTL
	}
	nowMs := time.Now().UTC().UnixMilli()
	expiresMs := nowMs + max(ttl.Milliseconds(), 1)

	res, err := s.db.ExecContext(ctx, `
		UPDATE triage_leases
		SET expires_at = ?
		WHERE project_id = ? AND owner_id = ? AND expires_at > ?`,
		expiresMs, projectID, ownerID, nowMs)
	if err != nil {
		return fmt.Errorf("renew triage lease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("renew triage lease rows: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("%w: triage lease lost for project %s", ErrTriageBusy, projectID)
	}
	return nil
}

// ReleaseTriageLease deletes the project lease only when held by ownerID.
func (s *Store) ReleaseTriageLease(ctx context.Context, projectID, ownerID string) error {
	projectID = strings.TrimSpace(projectID)
	ownerID = strings.TrimSpace(ownerID)
	if projectID == "" || ownerID == "" {
		return fmt.Errorf("%w: project_id and owner_id are required", ErrInvalidInput)
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM triage_leases WHERE project_id = ? AND owner_id = ?`, projectID, ownerID)
	if err != nil {
		return fmt.Errorf("release triage lease: %w", err)
	}
	return nil
}

func (s *Store) startLeaseHeartbeat(parent context.Context, projectID, ownerID string, ttl time.Duration, onLost func()) func() {
	hbCtx, cancel := context.WithCancel(parent)
	interval := max(ttl/3, time.Millisecond)
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				err := s.RenewTriageLease(hbCtx, projectID, ownerID, ttl)
				if errors.Is(err, ErrTriageBusy) {
					if onLost != nil {
						onLost()
					}
					return
				}
				if hbCtx.Err() != nil {
					return
				}
			}
		}
	})
	return func() {
		cancel()
		wg.Wait()
	}
}

// RunTriage executes a lightweight offline triage pass over one project.
// Dry-run returns a preview with strictly zero DB writes (no lease acquisition).
func (s *Service) RunTriage(ctx context.Context, req TriageRequest) (TriageResult, error) {
	if s == nil || s.store == nil {
		return TriageResult{}, fmt.Errorf("%w: findings service is not initialized", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(req.WorkDir) == "" {
		return TriageResult{}, fmt.Errorf("%w: work_dir is required", ErrInvalidInput)
	}
	canonDir := s.store.ResolveProjectDir(req.WorkDir)
	if canonDir == "" {
		return TriageResult{}, fmt.Errorf("%w: work_dir is invalid", ErrInvalidInput)
	}

	projectID := ProjectID(canonDir)
	project, err := s.store.getProjectByID(ctx, projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return TriageResult{NoOp: true, DryRun: req.DryRun}, nil
	}
	if err != nil {
		return TriageResult{}, err
	}

	targetHead, canResolveUpstream := detectGitHead(ctx, canonDir)
	dirtyFiles := listDirtyTrackedFiles(ctx, canonDir)

	openFindings, activeClusters, err := s.store.loadTriageState(ctx, project.ID)
	if err != nil {
		return TriageResult{}, err
	}
	if !req.Force && !needsTriage(openFindings, activeClusters, targetHead, canResolveUpstream) {
		return TriageResult{
			NoOp:               true,
			DryRun:             req.DryRun,
			TargetHead:         targetHead,
			CanResolveUpstream: canResolveUpstream,
			DirtyFiles:         dirtyFiles,
		}, nil
	}

	ownerID := cmp.Or(strings.TrimSpace(req.OwnerID), newTriageID("own"))
	analyzeCtx, cancelAnalyze := context.WithCancel(WithDisableFindings(ctx, true))
	defer cancelAnalyze()
	var leaseLost atomic.Bool

	if !req.DryRun {
		ttl := req.LeaseTTL
		if ttl <= 0 {
			ttl = defaultTriageLeaseTTL
		}
		if err := s.store.AcquireTriageLease(ctx, project.ID, ownerID, ttl); err != nil {
			return TriageResult{}, err
		}
		defer func() {
			_ = s.store.ReleaseTriageLease(context.WithoutCancel(ctx), project.ID, ownerID)
		}()
		stopHB := s.store.startLeaseHeartbeat(ctx, project.ID, ownerID, ttl, func() {
			leaseLost.Store(true)
			cancelAnalyze()
		})
		defer stopHB()

		// Re-read inside the lease so a concurrent commit right before acquisition is not redone.
		project, err = s.store.getProjectByID(ctx, project.ID)
		if err != nil {
			return TriageResult{}, err
		}
		openFindings, activeClusters, err = s.store.loadTriageState(ctx, project.ID)
		if err != nil {
			return TriageResult{}, err
		}
		if !req.Force && !needsTriage(openFindings, activeClusters, targetHead, canResolveUpstream) {
			return TriageResult{
				NoOp:               true,
				DryRun:             false,
				TargetHead:         targetHead,
				CanResolveUpstream: canResolveUpstream,
				DirtyFiles:         dirtyFiles,
			}, nil
		}
	}

	viewDir := canonDir
	if canResolveUpstream {
		deckHome := cmp.Or(s.store.deckHome, s.cfg.AppHome)
		if deckHome == "" {
			return TriageResult{}, fmt.Errorf("%w: deckHome is required for detached git worktree triage", ErrInvalidInput)
		}
		tmpRoot := filepath.Join(deckHome, "tmp")
		if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
			return TriageResult{}, fmt.Errorf("create triage tmp dir: %w", err)
		}
		viewDir = filepath.Join(tmpRoot, "triage-"+project.ID+"-"+safeWorktreeOwner(ownerID))
		_ = os.RemoveAll(viewDir)
		_, _ = runGitCmd(ctx, canonDir, "worktree", "prune")
		defer cleanupTriageWorktree(ctx, canonDir, viewDir)
		if _, err := runGitCmd(ctx, canonDir, "worktree", "add", "--detach", viewDir, targetHead); err != nil {
			return TriageResult{}, fmt.Errorf("create triage worktree: %w", err)
		}
	}

	input := TriageInput{
		Project:            project,
		Open:               slices.Clone(openFindings),
		ActiveClusters:     slices.Clone(activeClusters),
		ViewDir:            viewDir,
		TargetHead:         targetHead,
		CanResolveUpstream: canResolveUpstream,
		DirtyFiles:         slices.Clone(dirtyFiles),
	}

	var proposal TriageProposal
	if s.cfg.TriageAnalyzer != nil {
		proposal, err = s.cfg.TriageAnalyzer.Analyze(analyzeCtx, input)
	} else {
		proposal, err = defaultTriageAnalyze(analyzeCtx, input)
	}
	if err != nil {
		if leaseLost.Load() {
			return TriageResult{}, fmt.Errorf("%w: triage lease lost during analyze: %v", ErrTriageBusy, err)
		}
		if !req.DryRun {
			errMsg := err.Error()
			if s.cfg.Secrets != nil {
				secrets, secErr := collectTriageSecrets(context.WithoutCancel(ctx), s.cfg.Secrets, openFindings)
				if secErr != nil {
					s.recordDropped("secret_store_err")
					errMsg = "triage analyze failed (secret store unavailable)"
				} else {
					errMsg = CropSanitizedText(ScrubFullText(errMsg, secrets), MaxObserverInputBytes)
				}
			} else {
				errMsg = CropSanitizedText(ScrubFullText(errMsg, nil), MaxObserverInputBytes)
			}
			s.store.recordTriageErrorCAS(context.WithoutCancel(ctx), project.ID, ownerID, targetHead, len(openFindings), errMsg)
		}
		return TriageResult{}, fmt.Errorf("triage analyze: %w", err)
	}
	if leaseLost.Load() {
		return TriageResult{}, fmt.Errorf("%w: triage lease lost during analyze", ErrTriageBusy)
	}

	var secrets []string
	if s.cfg.Secrets != nil {
		secrets, err = collectTriageSecrets(ctx, s.cfg.Secrets, openFindings)
		if err != nil {
			s.recordDropped("secret_store_err")
			return TriageResult{}, fmt.Errorf("list bot secrets for triage: %w", err)
		}
	}

	now := time.Now().UTC()
	plan := buildTriageCommitPlan(project.ID, targetHead, canResolveUpstream, len(dirtyFiles) > 0, openFindings, activeClusters, proposal, secrets, now)

	if req.DryRun {
		return TriageResult{
			DryRun:             true,
			Run:                plan.run,
			Clusters:           plan.clusters,
			Findings:           plan.previewFindings,
			TargetHead:         targetHead,
			CanResolveUpstream: canResolveUpstream,
			DirtyFiles:         dirtyFiles,
		}, nil
	}

	run, err := s.store.commitTriageCAS(ctx, project.ID, ownerID, plan, now)
	if err != nil {
		return TriageResult{}, err
	}
	return TriageResult{
		Run:                run,
		Clusters:           plan.clusters,
		Findings:           plan.previewFindings,
		TargetHead:         targetHead,
		CanResolveUpstream: canResolveUpstream,
		DirtyFiles:         dirtyFiles,
	}, nil
}

func needsTriage(openFindings []Finding, activeClusters []Cluster, targetHead string, canResolveUpstream bool) bool {
	for _, f := range openFindings {
		if f.ClusterID == "" {
			return true
		}
	}
	if canResolveUpstream {
		for _, c := range activeClusters {
			if c.LastCheckedHead != targetHead {
				return true
			}
		}
	}
	return false
}

type triageFindingPatch struct {
	id            string
	clusterID     string
	dismiss       bool
	dismissReason string
}

type triageCommitPlan struct {
	run                TriageRun
	clusters           []Cluster
	uncheckedActiveIDs []string
	resolvedClusterIDs []string
	findingPatches     []triageFindingPatch
	previewFindings    []Finding
	targetHead         string
	canResolveUpstream bool
	workDirDirty       bool
}

func buildTriageCommitPlan(
	projectID, targetHead string,
	canResolveUpstream, workDirDirty bool,
	openFindings []Finding,
	activeClusters []Cluster,
	proposal TriageProposal,
	secrets []string,
	now time.Time,
) triageCommitPlan {
	activeByID := make(map[string]Cluster, len(activeClusters))
	for _, c := range activeClusters {
		activeByID[c.ID] = c
	}

	clusterByID := make(map[string]Cluster, len(proposal.Clusters))
	clusterOrder := make([]string, 0, len(proposal.Clusters))
	for _, c := range proposal.Clusters {
		c.ID = strings.TrimSpace(c.ID)
		c.Title = CropSanitizedText(strings.TrimSpace(ScrubFullText(c.Title, secrets)), MaxTitleBytes)
		c.Summary = CropSanitizedText(strings.TrimSpace(ScrubFullText(c.Summary, secrets)), MaxDetailBytes)
		c.IssueURL = sanitizeHTTPURL(ScrubFullText(strings.TrimSpace(c.IssueURL), secrets))
		if c.ID == "" {
			c.ID = newTriageID("cls")
		} else if existing, ok := activeByID[c.ID]; ok {
			c.Title = cmp.Or(c.Title, existing.Title)
			c.Summary = cmp.Or(c.Summary, existing.Summary)
			c.Axis = cmp.Or(strings.TrimSpace(c.Axis), existing.Axis)
			c.IssueURL = cmp.Or(c.IssueURL, existing.IssueURL)
		}
		c.ProjectID = projectID
		c.Axis = strings.TrimSpace(c.Axis)
		if c.Axis != AxisProjectDomain && c.Axis != AxisAgentInvariant {
			c.Axis = AxisProjectDomain
		}
		c.Title = cmp.Or(c.Title, c.ID)
		c.Status = strings.TrimSpace(c.Status)
		switch c.Status {
		case ClusterStatusActive, ClusterStatusResolvedUpstream, ClusterStatusDismissed:
		default:
			c.Status = ClusterStatusActive
		}
		if c.Status == ClusterStatusResolvedUpstream && !canResolveUpstream {
			c.Status = ClusterStatusActive
		}
		if canResolveUpstream {
			c.LastCheckedHead = targetHead
		} else if existing, ok := activeByID[c.ID]; ok {
			c.LastCheckedHead = existing.LastCheckedHead
		}
		c.WorkDirDirty = workDirDirty
		c.UpdatedAt = now
		if _, exists := clusterByID[c.ID]; !exists {
			clusterOrder = append(clusterOrder, c.ID)
		}
		clusterByID[c.ID] = c
	}

	resolvedSet := make(map[string]bool)
	if canResolveUpstream {
		for _, id := range proposal.ResolvedClusterIDs {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if c, ok := clusterByID[id]; ok {
				c.Status = ClusterStatusResolvedUpstream
				clusterByID[id] = c
				resolvedSet[id] = true
				continue
			}
			if existing, ok := activeByID[id]; ok {
				existing.Status = ClusterStatusResolvedUpstream
				existing.LastCheckedHead = targetHead
				existing.WorkDirDirty = workDirDirty
				existing.UpdatedAt = now
				clusterByID[id] = existing
				clusterOrder = append(clusterOrder, id)
				resolvedSet[id] = true
			}
		}
		for _, id := range clusterOrder {
			if clusterByID[id].Status == ClusterStatusResolvedUpstream {
				resolvedSet[id] = true
			}
		}
	}

	clusters := make([]Cluster, 0, len(clusterOrder))
	for _, id := range clusterOrder {
		clusters = append(clusters, clusterByID[id])
	}

	uncheckedActiveIDs := make([]string, 0)
	if canResolveUpstream {
		for _, c := range activeClusters {
			if _, touched := clusterByID[c.ID]; !touched {
				uncheckedActiveIDs = append(uncheckedActiveIDs, c.ID)
			}
		}
	}

	validClusterIDs := make(map[string]bool, len(activeByID)+len(clusterByID))
	for id := range activeByID {
		validClusterIDs[id] = true
	}
	for id := range clusterByID {
		validClusterIDs[id] = true
	}

	openByID := make(map[string]Finding, len(openFindings))
	for _, f := range openFindings {
		openByID[f.ID] = f
	}

	patchByID := make(map[string]triageFindingPatch, len(proposal.Findings))
	for _, pf := range proposal.Findings {
		cur, ok := openByID[pf.ID]
		if !ok {
			continue
		}
		patch := patchByID[pf.ID]
		patch.id = pf.ID
		if cid := strings.TrimSpace(pf.ClusterID); cid != "" && validClusterIDs[cid] {
			patch.clusterID = cid
			cur.ClusterID = cid
		}
		// Ignore LLM-initiated status="dismissed" proposals; only human actions dismiss findings.
		if patch.clusterID != "" {
			patchByID[pf.ID] = patch
			openByID[pf.ID] = cur
		}
	}

	findingPatches := slices.Collect(maps.Values(patchByID))
	slices.SortFunc(findingPatches, func(a, b triageFindingPatch) int {
		return cmp.Compare(a.id, b.id)
	})

	resolvedClusterIDs := slices.Sorted(maps.Keys(resolvedSet))
	resolvedCount := 0
	previewFindings := make([]Finding, 0, len(openFindings))
	for _, orig := range openFindings {
		cur := openByID[orig.ID]
		if cur.Status == StatusOpen && resolvedSet[cur.ClusterID] {
			cur.Status = StatusResolved
			if cur.ActionType == "" {
				cur.ActionType = ActionTypeResolved
			}
			cur.UpdatedAt = now
			resolvedCount++
		}
		previewFindings = append(previewFindings, cur)
	}

	summary := cmp.Or(
		CropSanitizedText(strings.TrimSpace(ScrubFullText(proposal.SummaryMD, secrets)), MaxObserverInputBytes),
		fmt.Sprintf("Triaged %d open finding(s) across %d cluster update(s); %d resolved.", len(openFindings), len(clusters), resolvedCount),
	)

	return triageCommitPlan{
		run: TriageRun{
			ID:            newTriageID("trg"),
			ProjectID:     projectID,
			TargetHead:    targetHead,
			Status:        TriageStatusOK,
			SummaryMD:     summary,
			FindingCount:  len(openFindings),
			ResolvedCount: resolvedCount,
			CreatedAt:     now,
		},
		clusters:           clusters,
		uncheckedActiveIDs: uncheckedActiveIDs,
		resolvedClusterIDs: resolvedClusterIDs,
		findingPatches:     findingPatches,
		previewFindings:    previewFindings,
		targetHead:         targetHead,
		canResolveUpstream: canResolveUpstream,
		workDirDirty:       workDirDirty,
	}
}

func (s *Store) commitTriageCAS(ctx context.Context, projectID, ownerID string, plan triageCommitPlan, now time.Time) (TriageRun, error) {
	nowMs := now.UTC().UnixMilli()
	dirtyInt := 0
	if plan.workDirDirty {
		dirtyInt = 1
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return TriageRun{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if err := verifyLeaseCASTx(ctx, tx, projectID, ownerID, nowMs); err != nil {
		return TriageRun{}, err
	}

	for _, c := range plan.clusters {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO clusters (
				id, project_id, status, title, summary, axis, issue_url, last_checked_head, workdir_dirty, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				status = excluded.status,
				title = excluded.title,
				summary = excluded.summary,
				axis = excluded.axis,
				issue_url = excluded.issue_url,
				last_checked_head = excluded.last_checked_head,
				workdir_dirty = excluded.workdir_dirty,
				updated_at = excluded.updated_at
			WHERE clusters.project_id = excluded.project_id AND clusters.status = 'active'`,
			c.ID, projectID, c.Status, c.Title, c.Summary, c.Axis, c.IssueURL, c.LastCheckedHead, dirtyInt, nowMs)
		if err != nil {
			return TriageRun{}, fmt.Errorf("upsert cluster %s: %w", c.ID, err)
		}
	}

	if plan.canResolveUpstream {
		for _, cid := range plan.uncheckedActiveIDs {
			if _, err := tx.ExecContext(ctx, `
				UPDATE clusters
				SET last_checked_head = ?, workdir_dirty = ?, updated_at = ?
				WHERE id = ? AND project_id = ? AND status = ?`,
				plan.targetHead, dirtyInt, nowMs, cid, projectID, ClusterStatusActive); err != nil {
				return TriageRun{}, fmt.Errorf("update cluster head %s: %w", cid, err)
			}
		}
	}

	for _, p := range plan.findingPatches {
		if p.clusterID != "" {
			if _, err := tx.ExecContext(ctx, `
				UPDATE findings
				SET cluster_id = ?, updated_at = ?
				WHERE id = ? AND project_id = ? AND status = ?
					AND EXISTS (SELECT 1 FROM clusters c WHERE c.id = ? AND c.project_id = ? AND c.status = 'active')`,
				p.clusterID, nowMs, p.id, projectID, StatusOpen, p.clusterID, projectID); err != nil {
				return TriageRun{}, fmt.Errorf("assign finding cluster %s: %w", p.id, err)
			}
		}
		if p.dismiss {
			if _, err := tx.ExecContext(ctx, `
				UPDATE findings
				SET status = ?,
					dismiss_reason = ?,
					action_type = CASE WHEN action_type = '' THEN ? ELSE action_type END,
					updated_at = ?
				WHERE id = ? AND project_id = ? AND status = ?`,
				StatusDismissed, p.dismissReason, ActionTypeDismissed, nowMs, p.id, projectID, StatusOpen); err != nil {
				return TriageRun{}, fmt.Errorf("dismiss finding %s: %w", p.id, err)
			}
		}
	}

	resolvedCount := 0
	if plan.canResolveUpstream {
		for _, cid := range plan.resolvedClusterIDs {
			res, err := tx.ExecContext(ctx, `
				UPDATE findings
				SET status = ?,
					action_type = CASE WHEN action_type = '' THEN ? ELSE action_type END,
					updated_at = ?
				WHERE project_id = ? AND cluster_id = ? AND status = ?
					AND EXISTS (SELECT 1 FROM clusters c WHERE c.id = ? AND c.project_id = ? AND c.status = ?)`,
				StatusResolved, ActionTypeResolved, nowMs, projectID, cid, StatusOpen,
				cid, projectID, ClusterStatusResolvedUpstream)
			if err != nil {
				return TriageRun{}, fmt.Errorf("resolve cluster findings %s: %w", cid, err)
			}
			n, _ := res.RowsAffected()
			resolvedCount += int(n)
		}
	}

	run := plan.run
	run.ResolvedCount = resolvedCount
	run.CreatedAt = time.UnixMilli(nowMs).UTC()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO triage_runs (id, project_id, target_head, status, summary_md, finding_count, resolved_count, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		run.ID, projectID, run.TargetHead, run.Status, run.SummaryMD, run.FindingCount, run.ResolvedCount, nowMs); err != nil {
		return TriageRun{}, fmt.Errorf("insert triage run: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE projects
		SET last_git_head = CASE WHEN ? != '' THEN ? ELSE last_git_head END,
			updated_at = ?
		WHERE id = ?`,
		plan.targetHead, plan.targetHead, nowMs, projectID); err != nil {
		return TriageRun{}, fmt.Errorf("update project head: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM triage_leases WHERE project_id = ? AND owner_id = ?`, projectID, ownerID); err != nil {
		return TriageRun{}, fmt.Errorf("delete triage lease: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return TriageRun{}, err
	}
	return run, nil
}

func (s *Store) recordTriageErrorCAS(ctx context.Context, projectID, ownerID, targetHead string, findingCount int, errMsg string) {
	nowMs := time.Now().UTC().UnixMilli()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()
	if verifyLeaseCASTx(ctx, tx, projectID, ownerID, nowMs) != nil {
		return
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO triage_runs (id, project_id, target_head, status, summary_md, finding_count, resolved_count, created_at)
		VALUES (?, ?, ?, ?, ?, ?, 0, ?)`,
		newTriageID("trg"), projectID, targetHead, TriageStatusError, errMsg, findingCount, nowMs)
	if err != nil {
		return
	}
	_ = tx.Commit()
}

func verifyLeaseCASTx(ctx context.Context, tx *sql.Tx, projectID, ownerID string, nowMs int64) error {
	var ok int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM triage_leases WHERE project_id = ? AND owner_id = ? AND expires_at > ?`,
		projectID, ownerID, nowMs,
	).Scan(&ok)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: triage lease lost for project %s", ErrTriageBusy, projectID)
	}
	if err != nil {
		return fmt.Errorf("verify triage lease: %w", err)
	}
	return nil
}

// ListTriageRuns returns recent triage runs (filtered to workDir when non-empty).
func (s *Store) ListTriageRuns(ctx context.Context, workDir string, limit int) ([]TriageRun, error) {
	var where string
	var args []any
	if strings.TrimSpace(workDir) != "" {
		where = " WHERE project_id = ?"
		args = append(args, ProjectID(s.ResolveProjectDir(workDir)))
	}
	if limit <= 0 {
		limit = 50
	} else if limit > 500 {
		limit = 500
	}
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx,
		`SELECT id, project_id, target_head, status, summary_md, finding_count, resolved_count, created_at
		 FROM triage_runs`+where+` ORDER BY created_at DESC, id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, fmt.Errorf("list triage runs: %w", err)
	}
	defer rows.Close()

	var out []TriageRun
	for rows.Next() {
		var r TriageRun
		var createdMs int64
		if err := rows.Scan(&r.ID, &r.ProjectID, &r.TargetHead, &r.Status, &r.SummaryMD, &r.FindingCount, &r.ResolvedCount, &createdMs); err != nil {
			return nil, err
		}
		r.CreatedAt = time.UnixMilli(createdMs).UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListClusters returns clusters (filtered to workDir when non-empty), newest updated first.
func (s *Store) ListClusters(ctx context.Context, workDir string) ([]Cluster, error) {
	var where string
	var args []any
	if strings.TrimSpace(workDir) != "" {
		where = " WHERE project_id = ?"
		args = append(args, ProjectID(s.ResolveProjectDir(workDir)))
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT id, project_id, status, title, summary, axis, issue_url, last_checked_head, workdir_dirty, updated_at
		 FROM clusters`+where+` ORDER BY updated_at DESC, id DESC`, args...)
	if err != nil {
		return nil, fmt.Errorf("list clusters: %w", err)
	}
	defer rows.Close()

	var out []Cluster
	for rows.Next() {
		var c Cluster
		var dirtyInt int
		var updatedMs int64
		if err := rows.Scan(&c.ID, &c.ProjectID, &c.Status, &c.Title, &c.Summary, &c.Axis, &c.IssueURL, &c.LastCheckedHead, &dirtyInt, &updatedMs); err != nil {
			return nil, err
		}
		c.WorkDirDirty = dirtyInt != 0
		c.UpdatedAt = time.UnixMilli(updatedMs).UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

// ExportInvariants writes unexported agent_invariant findings as JSONL to w and marks exported_at
// atomically inside a single BEGIN IMMEDIATE transaction.
func (s *Store) ExportInvariants(ctx context.Context, w io.Writer) (int, error) {
	if w == nil {
		return 0, fmt.Errorf("%w: writer is nil", ErrInvalidInput)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx,
		`SELECT `+selectFindingCols+`
		 FROM findings f JOIN projects p ON p.id = f.project_id
		 WHERE f.axis = ? AND f.exported_at IS NULL
		 ORDER BY f.created_at ASC, f.id ASC`,
		AxisAgentInvariant)
	if err != nil {
		return 0, fmt.Errorf("query invariants: %w", err)
	}

	var items []Finding
	for rows.Next() {
		f, err := scanFinding(rows)
		if err != nil {
			_ = rows.Close()
			return 0, err
		}
		items = append(items, f)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if len(items) == 0 {
		return 0, nil
	}

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, f := range items {
		if err := enc.Encode(f); err != nil {
			return 0, fmt.Errorf("encode invariant %s: %w", f.ID, err)
		}
	}

	nowMs := time.Now().UTC().UnixMilli()
	stmt, err := tx.PrepareContext(ctx, `UPDATE findings SET exported_at = ? WHERE id = ? AND exported_at IS NULL`)
	if err != nil {
		return 0, fmt.Errorf("prepare export update: %w", err)
	}
	defer stmt.Close()

	for _, f := range items {
		if _, err := stmt.ExecContext(ctx, nowMs, f.ID); err != nil {
			return 0, fmt.Errorf("mark invariant exported %s: %w", f.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(items), nil
}

func (s *Store) getProjectByID(ctx context.Context, projectID string) (ProjectSummary, error) {
	var p ProjectSummary
	var createdMs, updatedMs int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, canon_dir, display_name, last_git_head, created_at, updated_at FROM projects WHERE id = ?`,
		projectID,
	).Scan(&p.ID, &p.CanonDir, &p.DisplayName, &p.LastGitHead, &createdMs, &updatedMs)
	if err != nil {
		return ProjectSummary{}, err
	}
	p.CreatedAt = time.UnixMilli(createdMs).UTC()
	p.UpdatedAt = time.UnixMilli(updatedMs).UTC()
	return p, nil
}

func (s *Store) loadTriageState(ctx context.Context, projectID string) ([]Finding, []Cluster, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+selectFindingCols+`
		 FROM findings f JOIN projects p ON p.id = f.project_id
		 WHERE f.project_id = ? AND f.status = ?
		 ORDER BY f.created_at ASC, f.id ASC`,
		projectID, StatusOpen)
	if err != nil {
		return nil, nil, fmt.Errorf("list open findings for triage: %w", err)
	}
	var open []Finding
	for rows.Next() {
		f, err := scanFinding(rows)
		if err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		open = append(open, f)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, nil, err
	}
	_ = rows.Close()

	cRows, err := s.db.QueryContext(ctx,
		`SELECT id, project_id, status, title, summary, axis, issue_url, last_checked_head, workdir_dirty, updated_at
		 FROM clusters
		 WHERE project_id = ? AND status = ?
		 ORDER BY updated_at DESC, id DESC`,
		projectID, ClusterStatusActive)
	if err != nil {
		return nil, nil, fmt.Errorf("list active clusters for triage: %w", err)
	}
	defer cRows.Close()

	var clusters []Cluster
	for cRows.Next() {
		var c Cluster
		var dirtyInt int
		var updatedMs int64
		if err := cRows.Scan(&c.ID, &c.ProjectID, &c.Status, &c.Title, &c.Summary, &c.Axis, &c.IssueURL, &c.LastCheckedHead, &dirtyInt, &updatedMs); err != nil {
			return nil, nil, err
		}
		c.WorkDirDirty = dirtyInt != 0
		c.UpdatedAt = time.UnixMilli(updatedMs).UTC()
		clusters = append(clusters, c)
	}
	return open, clusters, cRows.Err()
}

func defaultTriageAnalyze(ctx context.Context, in TriageInput) (TriageProposal, error) {
	issues := listOpenGitHubIssues(ctx, in.ViewDir)

	activeByTitle := make(map[string]Cluster, len(in.ActiveClusters))
	for _, c := range in.ActiveClusters {
		activeByTitle[c.Axis+"|"+c.Title] = c
	}

	type group struct {
		axis       string
		signalKind string
		findings   []Finding
	}
	groups := make(map[string]*group)
	for _, f := range in.Open {
		if f.ClusterID != "" {
			continue
		}
		axis := cmp.Or(f.Axis, AxisProjectDomain)
		sig := cmp.Or(f.SignalKind, SignalManualNote)
		key := axis + "|" + sig
		g := groups[key]
		if g == nil {
			g = &group{axis: axis, signalKind: sig}
			groups[key] = g
		}
		g.findings = append(g.findings, f)
	}

	keys := slices.Sorted(maps.Keys(groups))
	var proposal TriageProposal
	for _, k := range keys {
		g := groups[k]
		title := fmt.Sprintf("[%s] %s", g.axis, g.signalKind)
		cluster := activeByTitle[g.axis+"|"+title]
		if cluster.ID == "" {
			cluster = Cluster{
				ID:        newTriageID("cls"),
				ProjectID: in.Project.ID,
				Status:    ClusterStatusActive,
				Title:     title,
				Axis:      g.axis,
			}
		}
		cluster.Status = ClusterStatusActive
		cluster.Summary = fmt.Sprintf("%d unclustered open finding(s)", len(g.findings))
		if cluster.IssueURL == "" {
			for _, iss := range issues {
				if strings.Contains(strings.ToLower(iss.Title), strings.ToLower(g.signalKind)) {
					cluster.IssueURL = iss.URL
					break
				}
			}
		}
		proposal.Clusters = append(proposal.Clusters, cluster)
		for _, f := range g.findings {
			f.ClusterID = cluster.ID
			proposal.Findings = append(proposal.Findings, f)
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "## Triage Summary (%s)\n\n", in.Project.DisplayName)
	if in.CanResolveUpstream {
		fmt.Fprintf(&b, "- Target HEAD: `%s`\n", in.TargetHead)
	} else {
		b.WriteString("- Target HEAD: unavailable (non-Git or unborn HEAD; auto-resolve disabled)\n")
	}
	fmt.Fprintf(&b, "- Open findings inspected: %d\n", len(in.Open))
	fmt.Fprintf(&b, "- Clusters updated: %d\n", len(proposal.Clusters))
	if len(in.DirtyFiles) > 0 {
		fmt.Fprintf(&b, "- Dirty tracked files in working tree: %d (%s)\n", len(in.DirtyFiles), strings.Join(in.DirtyFiles, ", "))
	}
	if len(issues) > 0 {
		b.WriteString("\n### Open GitHub Issues\n")
		for _, iss := range issues {
			fmt.Fprintf(&b, "- #%d %s (%s)\n", iss.Number, iss.Title, iss.URL)
		}
	}
	proposal.SummaryMD = b.String()
	return proposal, nil
}

func listOpenGitHubIssues(parent context.Context, dir string) []IssueMatch {
	if dir == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, ghCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gh", "issue", "list", "--state", "open", "--json", "number,title,url", "--limit", "20")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	var matches []IssueMatch
	if json.Unmarshal(out, &matches) != nil {
		return nil
	}
	return matches
}

func detectGitHead(parent context.Context, dir string) (string, bool) {
	out, err := runGitCmd(parent, dir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return "", false
	}
	head := strings.TrimSpace(out)
	if head == "" {
		return "", false
	}
	return head, true
}

func listDirtyTrackedFiles(parent context.Context, dir string) []string {
	out, err := runGitCmd(parent, dir, "status", "--porcelain", "--untracked-files=no")
	if err != nil || out == "" {
		return nil
	}
	var files []string
	for line := range strings.Lines(out) {
		line = strings.TrimRight(line, "\r\n")
		if len(line) < 4 {
			continue
		}
		files = append(files, strings.TrimSpace(line[3:]))
	}
	return files
}

func cleanupTriageWorktree(parent context.Context, canonDir, viewDir string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), triageGitTimeout)
	defer cancel()
	_, _ = runGitCmd(ctx, canonDir, "worktree", "remove", "--force", viewDir)
	_ = os.RemoveAll(viewDir)
	_, _ = runGitCmd(ctx, canonDir, "worktree", "prune")
}

func runGitCmd(parent context.Context, dir string, args ...string) (string, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, triageGitTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := errors.AsType[*exec.ExitError](err); ok && len(ee.Stderr) > 0 {
			return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(ee.Stderr)))
		}
		return "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return string(out), nil
}

func collectTriageSecrets(ctx context.Context, enumerator SecretEnumerator, openFindings []Finding) ([]string, error) {
	seenBots := map[string]bool{"": true}
	var botIDs []string
	botIDs = append(botIDs, "")
	for _, f := range openFindings {
		bid := strings.TrimSpace(f.Provenance["bot_id"])
		if !seenBots[bid] {
			seenBots[bid] = true
			botIDs = append(botIDs, bid)
		}
	}
	var all []string
	seenVal := make(map[string]bool)
	for _, bid := range botIDs {
		vals, err := enumerator.ListSecretValues(ctx, bid)
		if err != nil {
			return nil, err
		}
		for _, v := range vals {
			if v != "" && !seenVal[v] {
				seenVal[v] = true
				all = append(all, v)
			}
		}
	}
	return all, nil
}

func sanitizeHTTPURL(raw string) string {
	if raw == "" || strings.ContainsAny(raw, " \t\r\n") {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		return u.String()
	default:
		return ""
	}
}

func safeWorktreeOwner(ownerID string) string {
	valid := len(ownerID) > 0 && len(ownerID) <= 40
	if valid {
		for _, r := range ownerID {
			if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-') {
				valid = false
				break
			}
		}
	}
	if valid {
		return ownerID
	}
	sum := sha256.Sum256([]byte(ownerID))
	return hex.EncodeToString(sum[:8])
}

func newTriageID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}
