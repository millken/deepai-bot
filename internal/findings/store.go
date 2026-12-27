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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/millken/deepai/pkg/config"
	_ "modernc.org/sqlite"
)

const (
	sqliteDSNParams = "?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate"
	gitCmdTimeout   = 500 * time.Millisecond
	gitCacheTTL     = 5 * time.Second
)

const schemaDDL = `
CREATE TABLE IF NOT EXISTS projects (
    id                TEXT PRIMARY KEY,
    canon_dir         TEXT NOT NULL UNIQUE,
    display_name      TEXT NOT NULL,
    last_git_head     TEXT NOT NULL DEFAULT '',
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS clusters (
    id                TEXT PRIMARY KEY,
    project_id        TEXT NOT NULL REFERENCES projects(id),
    status            TEXT NOT NULL DEFAULT 'active',
    title             TEXT NOT NULL,
    summary           TEXT NOT NULL DEFAULT '',
    axis              TEXT NOT NULL,
    issue_url         TEXT NOT NULL DEFAULT '',
    last_checked_head TEXT NOT NULL DEFAULT '',
    workdir_dirty     INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_clusters_proj_status
    ON clusters(project_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS findings (
    id                TEXT PRIMARY KEY,
    project_id        TEXT NOT NULL REFERENCES projects(id),
    source            TEXT NOT NULL,
    plane             TEXT NOT NULL,
    signal_kind       TEXT NOT NULL,
    axis              TEXT NOT NULL,
    target_hint       TEXT NOT NULL,
    severity          TEXT NOT NULL DEFAULT 'medium',
    status            TEXT NOT NULL DEFAULT 'open',
    title             TEXT NOT NULL,
    detail            TEXT NOT NULL,
    files_json        TEXT NOT NULL DEFAULT '[]',
    evidence          TEXT NOT NULL DEFAULT '',
    provenance_json   TEXT NOT NULL DEFAULT '{}',
    git_head          TEXT NOT NULL DEFAULT '',
    git_dirty         INTEGER,
    dedup_key         TEXT,
    occurrence_count  INTEGER NOT NULL DEFAULT 1,
    cluster_id        TEXT REFERENCES clusters(id),
    action_type       TEXT NOT NULL DEFAULT '',
    action_ref_json   TEXT NOT NULL DEFAULT '{}',
    action_started_at INTEGER,
    action_token      TEXT NOT NULL DEFAULT '',
    dismiss_reason    TEXT NOT NULL DEFAULT '',
    exported_at       INTEGER,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_findings_proj_status
    ON findings(project_id, status, updated_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_findings_dedup_open
    ON findings(dedup_key)
    WHERE dedup_key IS NOT NULL AND status = 'open';
CREATE INDEX IF NOT EXISTS idx_findings_dedup_dismissed
    ON findings(dedup_key)
    WHERE dedup_key IS NOT NULL AND status = 'dismissed';
CREATE INDEX IF NOT EXISTS idx_findings_export
    ON findings(axis, exported_at)
    WHERE axis = 'agent_invariant' AND exported_at IS NULL;

CREATE TABLE IF NOT EXISTS triage_runs (
    id                TEXT PRIMARY KEY,
    project_id        TEXT NOT NULL REFERENCES projects(id),
    target_head       TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL,
    summary_md        TEXT NOT NULL DEFAULT '',
    finding_count     INTEGER NOT NULL DEFAULT 0,
    resolved_count    INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS triage_leases (
    project_id        TEXT PRIMARY KEY REFERENCES projects(id),
    owner_id          TEXT NOT NULL,
    expires_at        INTEGER NOT NULL
);
`

type gitCacheEntry struct {
	head      string
	dirty     *bool
	fetchedAt time.Time
}

// Store persists project findings in an isolated SQLite WAL database.
type Store struct {
	db      *sql.DB
	deckHome string

	gitMu    sync.Mutex
	gitCache map[string]gitCacheEntry
}

// OpenStore opens or creates findings.db with WAL mode and runs idempotent migrations.
func OpenStore(dbPath, deckHome string) (*Store, error) {
	dbPath = strings.TrimSpace(dbPath)
	if dbPath == "" {
		return nil, fmt.Errorf("%w: dbPath is required", ErrInvalidInput)
	}
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("create findings db dir: %w", err)
		}
	}
	db, err := sql.Open("sqlite", dbPath+sqliteDSNParams)
	if err != nil {
		return nil, fmt.Errorf("open findings db: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schemaDDL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate findings db: %w", err)
	}
	if err := ensureFindingColumn(db, "action_token", "TEXT NOT NULL DEFAULT ''"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate findings action_token: %w", err)
	}
	if deckHome == "" {
		if h := config.Home(); h != "" {
			deckHome = filepath.Join(h, "deck")
		}
	}
	return &Store{
		db:       db,
		deckHome:  canonicalPath(deckHome),
		gitCache: make(map[string]gitCacheEntry),
	}, nil
}

// Close closes the underlying SQLite connection pool.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// ResolveProjectDir canonicalizes workDir and maps managed worktrees back to the parent repo root.
func ResolveProjectDir(workDir string) string {
	return resolveProjectDirWithRoots(workDir, defaultWorktreeRoots())
}

// ResolveProjectDir uses the store's configured deckHome (in addition to default roots).
func (s *Store) ResolveProjectDir(workDir string) string {
	roots := defaultWorktreeRoots()
	if s != nil && s.deckHome != "" {
		roots = append(roots, filepath.Join(s.deckHome, "worktrees"))
	}
	return resolveProjectDirWithRoots(workDir, roots)
}

func defaultWorktreeRoots() []string {
	h := config.Home()
	if h == "" {
		return nil
	}
	ch := canonicalPath(h)
	return []string{
		filepath.Join(ch, "worktrees"),
		filepath.Join(ch, "deck", "worktrees"),
	}
}

func canonicalPath(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if strings.HasPrefix(dir, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dir = filepath.Join(home, dir[2:])
		}
	} else if dir == "~" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dir = home
		}
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return filepath.Clean(dir)
}

func resolveProjectDirWithRoots(workDir string, wtRoots []string) string {
	dir := canonicalPath(workDir)
	if dir == "" {
		return ""
	}
	// Strip workflow/tool managed "<repo>/.worktrees/<name>[/...]" suffix.
	sep := string(filepath.Separator)
	marker := sep + ".worktrees" + sep
	if idx := strings.Index(dir, marker); idx > 0 {
		return canonicalPath(dir[:idx])
	}
	if strings.HasSuffix(dir, sep+".worktrees") {
		return canonicalPath(strings.TrimSuffix(dir, sep+".worktrees"))
	}
	for _, root := range wtRoots {
		if root == "" {
			continue
		}
		cr := canonicalPath(root)
		prefix := cr + sep
		if !strings.HasPrefix(dir, prefix) {
			continue
		}
		if repo := gitCommonParentDir(dir); repo != "" {
			return canonicalPath(repo)
		}
	}
	return dir
}

func gitCommonParentDir(dir string) string {
	ctx, cancel := context.WithTimeout(context.Background(), gitCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--path-format=absolute", "--git-common-dir")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	commonDir := filepath.Clean(strings.TrimSpace(string(out)))
	if commonDir == "" {
		return ""
	}
	if filepath.Base(commonDir) == ".git" {
		return filepath.Dir(commonDir)
	}
	return ""
}

// ProjectID returns the deterministic <slug>-<sha256(canonDir)[:8]> key for a canonical project directory.
func ProjectID(canonDir string) string {
	canonDir = filepath.Clean(strings.TrimSpace(canonDir))
	sum := sha256.Sum256([]byte(canonDir))
	slug := slugify(filepath.Base(canonDir))
	return slug + "-" + hex.EncodeToString(sum[:4])
}

func slugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case !prevDash && b.Len() > 0:
			b.WriteByte('-')
			prevDash = true
		}
		if b.Len() >= 32 {
			break
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "project"
	}
	return out
}

// GitSnapshot returns cached (5s TTL) git HEAD and tracked-file dirty state for canonDir.
func (s *Store) GitSnapshot(ctx context.Context, canonDir string) (head string, dirty *bool) {
	if canonDir == "" {
		return "", nil
	}
	now := time.Now()
	s.gitMu.Lock()
	if entry, ok := s.gitCache[canonDir]; ok && now.Sub(entry.fetchedAt) < gitCacheTTL {
		h := entry.head
		var d *bool
		if entry.dirty != nil {
			d = new(*entry.dirty)
		}
		s.gitMu.Unlock()
		return h, d
	}
	s.gitMu.Unlock()

	head, dirty = runGitStatus(ctx, canonDir)
	var cachedDirty *bool
	if dirty != nil {
		cachedDirty = new(*dirty)
	}
	s.gitMu.Lock()
	s.gitCache[canonDir] = gitCacheEntry{head: head, dirty: cachedDirty, fetchedAt: now}
	s.gitMu.Unlock()
	return head, dirty
}

func runGitStatus(parent context.Context, dir string) (head string, dirty *bool) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, gitCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "-C", dir, "status", "--porcelain=v2", "--branch", "--untracked-files=no")
	out, err := cmd.Output()
	if err != nil {
		return "", nil
	}
	isDirty := false
	for line := range strings.Lines(string(out)) {
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			continue
		}
		if oid, ok := strings.CutPrefix(line, "# branch.oid "); ok {
			oid = strings.TrimSpace(oid)
			if oid != "" && oid != "(initial)" {
				head = oid
			}
			continue
		}
		if !strings.HasPrefix(line, "#") {
			isDirty = true
		}
	}
	return head, new(isDirty)
}

func upsertProjectTx(ctx context.Context, tx *sql.Tx, canonDir, gitHead string, nowMs int64) (string, error) {
	id := ProjectID(canonDir)
	display := filepath.Base(canonDir)
	if display == "" || display == "." || display == string(filepath.Separator) {
		display = canonDir
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO projects (id, canon_dir, display_name, last_git_head, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(canon_dir) DO UPDATE SET
			last_git_head = CASE WHEN excluded.last_git_head != '' THEN excluded.last_git_head ELSE projects.last_git_head END,
			updated_at = excluded.updated_at`,
		id, canonDir, display, gitHead, nowMs, nowMs)
	if err != nil {
		return "", fmt.Errorf("upsert project: %w", err)
	}
	var existingID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM projects WHERE canon_dir = ?`, canonDir).Scan(&existingID); err != nil {
		return "", fmt.Errorf("read project id: %w", err)
	}
	return existingID, nil
}

// UpsertProject inserts or refreshes a tracked project row.
func (s *Store) UpsertProject(ctx context.Context, canonDir, gitHead string, now time.Time) (string, error) {
	canonDir = canonicalPath(canonDir)
	if canonDir == "" {
		return "", fmt.Errorf("%w: project dir is required", ErrInvalidInput)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()
	id, err := upsertProjectTx(ctx, tx, canonDir, gitHead, now.UTC().UnixMilli())
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return id, nil
}

// InsertFinding persists a new finding row, upserting its project automatically.
func (s *Store) InsertFinding(ctx context.Context, f *Finding) error {
	if f == nil {
		return fmt.Errorf("%w: finding is nil", ErrInvalidInput)
	}
	if strings.TrimSpace(f.Title) == "" || strings.TrimSpace(f.Detail) == "" {
		return fmt.Errorf("%w: title and detail are required", ErrInvalidInput)
	}
	now := f.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()
	updatedMs := f.UpdatedAt.UTC().UnixMilli()
	if f.UpdatedAt.IsZero() {
		updatedMs = nowMs
	}
	if f.ID == "" {
		f.ID = newFindingID()
	}
	f.Status = cmp.Or(f.Status, StatusOpen)
	f.Severity = cmp.Or(f.Severity, SeverityMedium)
	if f.OccurrenceCount < 1 {
		f.OccurrenceCount = 1
	}

	filesJSON := marshalStringSlice(f.Files)
	provJSON := marshalStringMap(f.Provenance)
	actionRefJSON := marshalActionRef(f.ActionRef)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	projectID := f.ProjectID
	if f.ProjectDir != "" {
		canon := canonicalPath(f.ProjectDir)
		projectID, err = upsertProjectTx(ctx, tx, canon, f.GitHead, updatedMs)
		if err != nil {
			return err
		}
		f.ProjectDir = canon
		f.ProjectID = projectID
	}
	if projectID == "" {
		return fmt.Errorf("%w: project_id or project_dir is required", ErrInvalidInput)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO findings (
			id, project_id, source, plane, signal_kind, axis, target_hint, severity, status,
			title, detail, files_json, evidence, provenance_json, git_head, git_dirty,
			dedup_key, occurrence_count, cluster_id, action_type, action_ref_json,
			action_started_at, dismiss_reason, exported_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		f.ID, projectID, f.Source, f.Plane, f.SignalKind, f.Axis, f.TargetHint, f.Severity, f.Status,
		f.Title, f.Detail, filesJSON, f.Evidence, provJSON, f.GitHead, nullBoolInt(f.GitDirty),
		nullString(f.DedupKey), f.OccurrenceCount, nullString(f.ClusterID), f.ActionType, actionRefJSON,
		nullTimeMs(f.ActionStartedAt), f.DismissReason, nullTimeMs(f.ExportedAt), nowMs, updatedMs)
	if err != nil {
		return fmt.Errorf("insert finding: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	f.CreatedAt = time.UnixMilli(nowMs).UTC()
	f.UpdatedAt = time.UnixMilli(updatedMs).UTC()
	return nil
}

// UpsertHardSignal deduplicates a Channel A hard signal within the UTC calendar day of now.
// If the same dedup_key was already dismissed today, occurrence_count is incremented and suppressed=true.
func (s *Store) UpsertHardSignal(ctx context.Context, f *Finding, targetKey string, now time.Time) (id string, suppressed bool, err error) {
	if f == nil {
		return "", false, fmt.Errorf("%w: finding is nil", ErrInvalidInput)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	nowMs := now.UnixMilli()
	day := now.Format("2006-01-02")

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = tx.Rollback() }()

	projectID := f.ProjectID
	if f.ProjectDir != "" {
		canon := canonicalPath(f.ProjectDir)
		projectID, err = upsertProjectTx(ctx, tx, canon, f.GitHead, nowMs)
		if err != nil {
			return "", false, err
		}
		f.ProjectDir = canon
		f.ProjectID = projectID
	}
	if projectID == "" {
		return "", false, fmt.Errorf("%w: project_id or project_dir is required", ErrInvalidInput)
	}

	dedupKey := ComputeDedupKey(projectID, f.SignalKind, targetKey, day)
	f.DedupKey = dedupKey

	var dismissedID string
	err = tx.QueryRowContext(ctx,
		`SELECT id FROM findings WHERE dedup_key = ? AND status = 'dismissed' LIMIT 1`,
		dedupKey,
	).Scan(&dismissedID)
	if err == nil {
		if _, uerr := tx.ExecContext(ctx, `
			UPDATE findings
			SET occurrence_count = occurrence_count + 1,
				updated_at = ?,
				git_head = CASE WHEN ? != '' THEN ? ELSE git_head END,
				git_dirty = COALESCE(?, git_dirty)
			WHERE id = ?`, nowMs, f.GitHead, f.GitHead, nullBoolInt(f.GitDirty), dismissedID); uerr != nil {
			return "", false, fmt.Errorf("increment dismissed hard signal: %w", uerr)
		}
		if cerr := tx.Commit(); cerr != nil {
			return "", false, cerr
		}
		return dismissedID, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("check dismissed hard signal: %w", err)
	}

	newID := cmp.Or(f.ID, newFindingID())
	filesJSON := marshalStringSlice(f.Files)
	provJSON := marshalStringMap(f.Provenance)
	severity := cmp.Or(f.Severity, SeverityMedium)

	err = tx.QueryRowContext(ctx, `
		INSERT INTO findings (
			id, project_id, source, plane, signal_kind, axis, target_hint, severity, status,
			title, detail, files_json, evidence, provenance_json, git_head, git_dirty,
			dedup_key, occurrence_count, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
		ON CONFLICT(dedup_key) WHERE dedup_key IS NOT NULL AND status = 'open'
		DO UPDATE SET
			occurrence_count = findings.occurrence_count + 1,
			updated_at = excluded.updated_at,
			git_head = CASE WHEN excluded.git_head != '' THEN excluded.git_head ELSE findings.git_head END,
			git_dirty = COALESCE(excluded.git_dirty, findings.git_dirty)
		RETURNING id`,
		newID, projectID, cmp.Or(f.Source, SourceHardSignal), f.Plane, f.SignalKind, f.Axis, f.TargetHint, severity,
		f.Title, f.Detail, filesJSON, f.Evidence, provJSON, f.GitHead, nullBoolInt(f.GitDirty),
		dedupKey, nowMs, nowMs,
	).Scan(&id)
	if err != nil {
		return "", false, fmt.Errorf("upsert hard signal: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return "", false, err
	}
	f.ID = id
	f.CreatedAt = now
	f.UpdatedAt = now
	return id, false, nil
}

// ComputeDedupKey builds the daily Channel A aggregation key.
func ComputeDedupKey(projectID, signalKind, targetKey, day string) string {
	sum := sha256.Sum256([]byte(projectID + "|" + signalKind + "|" + targetKey + "|" + day))
	return hex.EncodeToString(sum[:])
}

const selectFindingCols = `
	f.id, f.project_id, p.canon_dir, f.source, f.plane, f.signal_kind, f.axis, f.target_hint,
	f.severity, f.status, f.title, f.detail, f.files_json, f.evidence, f.provenance_json,
	f.git_head, f.git_dirty, f.dedup_key, f.occurrence_count, f.cluster_id, f.action_type,
	f.action_ref_json, f.action_started_at, f.dismiss_reason, f.exported_at, f.created_at, f.updated_at
`

func getFindingQ(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, id string) (Finding, error) {
	row := q.QueryRowContext(ctx,
		`SELECT `+selectFindingCols+` FROM findings f JOIN projects p ON p.id = f.project_id WHERE f.id = ?`,
		id)
	f, err := scanFinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Finding{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return f, err
}

// GetFinding fetches a single finding by ID.
func (s *Store) GetFinding(ctx context.Context, id string) (Finding, error) {
	return getFindingQ(ctx, s.db, id)
}

// ListFindings queries findings matching opts, newest updated first.
func (s *Store) ListFindings(ctx context.Context, opts ListOptions) ([]Finding, error) {
	var where []string
	var args []any

	projectID := strings.TrimSpace(opts.ProjectID)
	if projectID == "" && strings.TrimSpace(opts.WorkDir) != "" {
		projectID = ProjectID(s.ResolveProjectDir(opts.WorkDir))
	}
	if projectID != "" {
		where = append(where, "f.project_id = ?")
		args = append(args, projectID)
	}

	status := strings.TrimSpace(opts.Status)
	switch status {
	case "", StatusOpen:
		where = append(where, "f.status = ?")
		args = append(args, StatusOpen)
	case "all":
	default:
		where = append(where, "f.status = ?")
		args = append(args, status)
	}

	limit := opts.Limit
	if limit <= 0 {
		limit = 100
	} else if limit > 500 {
		limit = 500
	}

	hasFilter := opts.AllowDir != nil || opts.AllowBot != nil
	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(selectFindingCols)
	b.WriteString(" FROM findings f JOIN projects p ON p.id = f.project_id")
	if len(where) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(where, " AND "))
	}
	b.WriteString(" ORDER BY f.updated_at DESC, f.id DESC")
	if !hasFilter {
		b.WriteString(" LIMIT ?")
		args = append(args, limit)
	}

	rows, err := s.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("list findings: %w", err)
	}
	defer rows.Close()

	var out []Finding
	for rows.Next() {
		f, err := scanFinding(rows)
		if err != nil {
			return nil, err
		}
		if opts.AllowDir != nil && !opts.AllowDir(f.ProjectDir) {
			continue
		}
		if opts.AllowBot != nil && !opts.AllowBot(f.Provenance["bot_id"]) {
			continue
		}
		out = append(out, f)
		if len(out) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListProjects returns all tracked projects with open and action counts.
func (s *Store) ListProjects(ctx context.Context) ([]ProjectSummary, error) {
	return s.ListProjectsFiltered(ctx, nil, nil)
}

// ListProjectsFiltered returns tracked projects matching allowDir with counts
// aggregated over findings matching allowBot (nil allows all).
func (s *Store) ListProjectsFiltered(ctx context.Context, allowDir func(canonDir string) bool, allowBot func(botID string) bool) ([]ProjectSummary, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, canon_dir, display_name, last_git_head, created_at, updated_at
		FROM projects
		ORDER BY updated_at DESC, id ASC`)
	if err != nil {
		return nil, fmt.Errorf("list projects: %w", err)
	}
	defer rows.Close()

	var projects []ProjectSummary
	idxByID := make(map[string]int)
	for rows.Next() {
		var p ProjectSummary
		var createdMs, updatedMs int64
		if err := rows.Scan(&p.ID, &p.CanonDir, &p.DisplayName, &p.LastGitHead, &createdMs, &updatedMs); err != nil {
			return nil, err
		}
		if allowDir != nil && !allowDir(p.CanonDir) {
			continue
		}
		p.CreatedAt = time.UnixMilli(createdMs).UTC()
		p.UpdatedAt = time.UnixMilli(updatedMs).UTC()
		p.ActionCounts = make(map[string]int)
		idxByID[p.ID] = len(projects)
		projects = append(projects, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	cRows, err := s.db.QueryContext(ctx, `
		SELECT project_id, status, action_type, COALESCE(json_extract(provenance_json, '$.bot_id'), ''), COUNT(*)
		FROM findings
		GROUP BY project_id, status, action_type, COALESCE(json_extract(provenance_json, '$.bot_id'), '')`)
	if err != nil {
		return nil, fmt.Errorf("count project findings: %w", err)
	}
	defer cRows.Close()

	hasBot := make(map[string]bool, len(projects))
	for cRows.Next() {
		var projID, status, actionType, botID string
		var cnt int
		if err := cRows.Scan(&projID, &status, &actionType, &botID, &cnt); err != nil {
			return nil, err
		}
		idx, ok := idxByID[projID]
		if !ok {
			continue
		}
		if allowBot != nil && !allowBot(botID) {
			continue
		}
		hasBot[projID] = true
		if status == StatusOpen {
			projects[idx].OpenCount += cnt
		}
		if actionType != "" {
			projects[idx].ActionCounts[actionType] += cnt
		}
	}
	if err := cRows.Err(); err != nil {
		return nil, err
	}
	if allowBot != nil {
		filtered := projects[:0]
		for _, p := range projects {
			if hasBot[p.ID] {
				filtered = append(filtered, p)
			}
		}
		projects = filtered
	}
	return projects, nil
}

// ProjectBotIDs returns distinct provenance bot_ids across findings in each project
// (or only projectID when non-empty).
func (s *Store) ProjectBotIDs(ctx context.Context, projectID string) (map[string][]string, error) {
	query := `SELECT DISTINCT project_id, COALESCE(json_extract(provenance_json, '$.bot_id'), '') FROM findings`
	var args []any
	if projectID != "" {
		query += ` WHERE project_id = ?`
		args = append(args, projectID)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project bot ids: %w", err)
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var pid, bid string
		if err := rows.Scan(&pid, &bid); err != nil {
			return nil, err
		}
		out[pid] = append(out[pid], bid)
	}
	return out, rows.Err()
}

// ClaimAction atomically transitions an open finding to actioning inside BEGIN IMMEDIATE
// and returns a unique per-claim token required by CompleteAction/ReleaseAction.
func (s *Store) ClaimAction(ctx context.Context, id, actionType string, now time.Time) (Finding, string, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()
	token := newActionToken()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Finding{}, "", err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		UPDATE findings
		SET status = 'actioning', action_started_at = ?, action_type = ?, action_token = ?, updated_at = ?
		WHERE id = ? AND status = 'open'`,
		nowMs, actionType, token, nowMs, id)
	if err != nil {
		return Finding{}, "", fmt.Errorf("claim action: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Finding{}, "", err
	}
	if n == 0 {
		var curStatus string
		err := tx.QueryRowContext(ctx, `SELECT status FROM findings WHERE id = ?`, id).Scan(&curStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return Finding{}, "", fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		if err != nil {
			return Finding{}, "", err
		}
		return Finding{}, "", fmt.Errorf("%w: finding %s is %s", ErrConflict, id, curStatus)
	}

	f, err := getFindingQ(ctx, tx, id)
	if err != nil {
		return Finding{}, "", err
	}
	if err := tx.Commit(); err != nil {
		return Finding{}, "", err
	}
	return f, token, nil
}

// CompleteAction transitions an actioning finding to actioned and records its ActionRef
// only when actionToken matches the active claim.
func (s *Store) CompleteAction(ctx context.Context, id, actionType, actionToken string, ref ActionRef, now time.Time) (Finding, error) {
	if actionToken == "" {
		return Finding{}, fmt.Errorf("%w: missing action claim token", ErrInvalidInput)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()
	refJSON := marshalActionRef(&ref)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Finding{}, err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		UPDATE findings
		SET status = 'actioned', action_type = ?, action_ref_json = ?, action_token = '', updated_at = ?
		WHERE id = ? AND status = 'actioning' AND action_token = ?`,
		actionType, refJSON, nowMs, id, actionToken)
	if err != nil {
		return Finding{}, fmt.Errorf("complete action: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Finding{}, err
	}
	if n == 0 {
		return Finding{}, claimConflictErr(ctx, tx, id, "complete")
	}

	f, err := getFindingQ(ctx, tx, id)
	if err != nil {
		return Finding{}, err
	}
	if err := tx.Commit(); err != nil {
		return Finding{}, err
	}
	return f, nil
}

// RecordActionRef records partial side-effect identifiers on the active claim
// without reverting the finding to open.
func (s *Store) RecordActionRef(ctx context.Context, id, actionToken string, ref ActionRef, now time.Time) error {
	if actionToken == "" {
		return fmt.Errorf("%w: missing action claim token", ErrInvalidInput)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `
		UPDATE findings
		SET action_ref_json = ?, updated_at = ?
		WHERE id = ? AND status = 'actioning' AND action_token = ?`,
		marshalActionRef(&ref), nowMs, id, actionToken)
	if err != nil {
		return fmt.Errorf("record action ref: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return claimConflictErr(ctx, tx, id, "record ref for")
	}
	return tx.Commit()
}

// ReleaseAction reverts an actioning finding back to open after an action failure
// only when actionToken matches the active claim.
func (s *Store) ReleaseAction(ctx context.Context, id, actionToken string, now time.Time) error {
	if actionToken == "" {
		return fmt.Errorf("%w: missing action claim token", ErrInvalidInput)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `
		UPDATE findings
		SET status = 'open', action_started_at = NULL, action_type = '', action_token = '', updated_at = ?
		WHERE id = ? AND status = 'actioning' AND action_token = ?`, nowMs, id, actionToken)
	if err != nil {
		return fmt.Errorf("release action: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return claimConflictErr(ctx, tx, id, "release")
	}
	return tx.Commit()
}

func claimConflictErr(ctx context.Context, tx *sql.Tx, id, op string) error {
	var curStatus string
	err := tx.QueryRowContext(ctx, `SELECT status FROM findings WHERE id = ?`, id).Scan(&curStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: cannot %s finding %s (status=%s or claim superseded)", ErrConflict, op, id, curStatus)
}

// UpdateStatus transitions a finding to resolved, dismissed, actioned (from actioning),
// or resets a stuck actioning finding back to open.
func (s *Store) UpdateStatus(ctx context.Context, id, status, reason string, now time.Time) (Finding, error) {
	f, _, err := s.updateStatus(ctx, id, status, reason, now)
	return f, err
}

func (s *Store) updateStatus(ctx context.Context, id, status, reason string, now time.Time) (Finding, bool, error) {
	status = strings.TrimSpace(status)
	reason = strings.TrimSpace(reason)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMs := now.UTC().UnixMilli()

	switch status {
	case StatusResolved, StatusDismissed, StatusOpen, StatusActioned:
	default:
		return Finding{}, false, fmt.Errorf("%w: unsupported status %q", ErrInvalidInput, status)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Finding{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var curStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM findings WHERE id = ?`, id).Scan(&curStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Finding{}, false, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return Finding{}, false, err
	}

	counted := false
	switch status {
	case StatusOpen:
		if curStatus != StatusActioning {
			return Finding{}, false, fmt.Errorf("%w: can only reset %s to open, got %s", ErrConflict, StatusActioning, curStatus)
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE findings
			SET status = 'open', action_type = '', action_started_at = NULL, action_token = '', dismiss_reason = '', updated_at = ?
			WHERE id = ?`, nowMs, id)
	case StatusActioned:
		if curStatus != StatusActioning {
			return Finding{}, false, fmt.Errorf("%w: can only mark %s as actioned, got %s", ErrConflict, StatusActioning, curStatus)
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE findings
			SET status = 'actioned', action_token = '', updated_at = ?
			WHERE id = ?`, nowMs, id)
	case StatusResolved:
		switch curStatus {
		case StatusOpen, StatusActioning:
			counted = true
			_, err = tx.ExecContext(ctx, `
				UPDATE findings
				SET status = 'resolved', action_type = 'resolved', action_started_at = NULL, action_token = '', updated_at = ?
				WHERE id = ?`, nowMs, id)
		case StatusActioned:
			// Preserve prior swarm/issue/skill attribution and avoid double-counting adoption.
			_, err = tx.ExecContext(ctx, `
				UPDATE findings
				SET status = 'resolved', action_type = CASE WHEN action_type = '' THEN 'resolved' ELSE action_type END,
					action_started_at = NULL, action_token = '', updated_at = ?
				WHERE id = ?`, nowMs, id)
		case StatusResolved:
		default:
			return Finding{}, false, fmt.Errorf("%w: cannot transition %s to %s", ErrConflict, curStatus, status)
		}
	case StatusDismissed:
		switch curStatus {
		case StatusOpen, StatusActioning:
			counted = true
			_, err = tx.ExecContext(ctx, `
				UPDATE findings
				SET status = 'dismissed', action_type = 'dismissed', action_started_at = NULL, action_token = '', dismiss_reason = ?, updated_at = ?
				WHERE id = ?`, reason, nowMs, id)
		case StatusActioned:
			_, err = tx.ExecContext(ctx, `
				UPDATE findings
				SET status = 'dismissed', action_type = CASE WHEN action_type = '' THEN 'dismissed' ELSE action_type END,
					action_started_at = NULL, action_token = '', dismiss_reason = ?, updated_at = ?
				WHERE id = ?`, reason, nowMs, id)
		case StatusDismissed:
		default:
			return Finding{}, false, fmt.Errorf("%w: cannot transition %s to %s", ErrConflict, curStatus, status)
		}
	}
	if err != nil {
		return Finding{}, false, fmt.Errorf("update finding status: %w", err)
	}

	f, err := getFindingQ(ctx, tx, id)
	if err != nil {
		return Finding{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Finding{}, false, err
	}
	return f, counted, nil
}

func scanFinding(scanner interface{ Scan(dest ...any) error }) (Finding, error) {
	var f Finding
	var filesJSON, provJSON, actionRefJSON string
	var gitDirty, actionStartedAt, exportedAt sql.NullInt64
	var dedupKey, clusterID sql.NullString
	var createdMs, updatedMs int64

	err := scanner.Scan(
		&f.ID, &f.ProjectID, &f.ProjectDir, &f.Source, &f.Plane, &f.SignalKind, &f.Axis, &f.TargetHint,
		&f.Severity, &f.Status, &f.Title, &f.Detail, &filesJSON, &f.Evidence, &provJSON,
		&f.GitHead, &gitDirty, &dedupKey, &f.OccurrenceCount, &clusterID, &f.ActionType,
		&actionRefJSON, &actionStartedAt, &f.DismissReason, &exportedAt, &createdMs, &updatedMs,
	)
	if err != nil {
		return Finding{}, err
	}
	if gitDirty.Valid {
		f.GitDirty = new(gitDirty.Int64 != 0)
	}
	if dedupKey.Valid {
		f.DedupKey = dedupKey.String
	}
	if clusterID.Valid {
		f.ClusterID = clusterID.String
	}
	if actionStartedAt.Valid {
		t := time.UnixMilli(actionStartedAt.Int64).UTC()
		f.ActionStartedAt = &t
	}
	if exportedAt.Valid {
		t := time.UnixMilli(exportedAt.Int64).UTC()
		f.ExportedAt = &t
	}
	f.CreatedAt = time.UnixMilli(createdMs).UTC()
	f.UpdatedAt = time.UnixMilli(updatedMs).UTC()

	if filesJSON != "" && filesJSON != "[]" {
		_ = json.Unmarshal([]byte(filesJSON), &f.Files)
	}
	if provJSON != "" && provJSON != "{}" {
		_ = json.Unmarshal([]byte(provJSON), &f.Provenance)
	}
	if actionRefJSON != "" && actionRefJSON != "{}" {
		var ref ActionRef
		if json.Unmarshal([]byte(actionRefJSON), &ref) == nil && (ref != (ActionRef{})) {
			f.ActionRef = &ref
		}
	}
	return f, nil
}

func ensureFindingColumn(db *sql.DB, col, spec string) error {
	rows, err := db.Query(`PRAGMA table_info(findings)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			return err
		}
		if name == col {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_, err = db.Exec("ALTER TABLE findings ADD COLUMN " + col + " " + spec)
	return err
}

func newFindingID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "fnd_" + hex.EncodeToString(b[:])
}

func newActionToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func marshalStringSlice(in []string) string {
	if len(in) == 0 {
		return "[]"
	}
	b, err := json.Marshal(in)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func marshalStringMap(in map[string]string) string {
	if len(in) == 0 {
		return "{}"
	}
	b, err := json.Marshal(in)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func marshalActionRef(ref *ActionRef) string {
	if ref == nil || *ref == (ActionRef{}) {
		return "{}"
	}
	b, err := json.Marshal(ref)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func nullString(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

func nullBoolInt(b *bool) sql.NullInt64 {
	if b == nil {
		return sql.NullInt64{}
	}
	var v int64
	if *b {
		v = 1
	}
	return sql.NullInt64{Int64: v, Valid: true}
}

func nullTimeMs(t *time.Time) sql.NullInt64 {
	if t == nil || t.IsZero() {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: t.UTC().UnixMilli(), Valid: true}
}
