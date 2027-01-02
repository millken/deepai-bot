package swarm

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

var (
	ErrSwarmNotFound  = errors.New("swarm not found")
	ErrMemberNotFound = errors.New("swarm member not found")
	ErrForbidden      = errors.New("swarm permission denied")
)

const maxShardedSpawn = 16

// Options configures the Swarm Manager.
type Options struct {
	DataDir        string // Root dir holding swarms.db and worktrees/<id>
	DBPath         string // Optional override for swarms.db path (defaults to <DataDir>/swarms.db)
	Host           Host
	ServerURL      string // Loopback URL injected into writable CLI workers as DEEPAI_SWARM_URL
	StallInterval  time.Duration
	StallThreshold time.Duration
	TurnTimeout    time.Duration // Per-turn wall-clock timeout (default 20m)
	MaxMemberTurns int           // Max turns per worker before budget pause (default 30)
	MaxSwarmTurns  int           // Max total worker turns per swarm before budget pause (default 120)
	Logger         *slog.Logger
}

type swarmEntry struct {
	state       *SwarmState
	plan        *Plan
	messages    []BoardMessage
	workerBusy  map[string]bool
	workerDone  map[string]chan struct{}
	killing     map[string]bool
	pending     map[string]bool
	cancels     map[string]context.CancelFunc
	nativeHist  map[string][]models.Message
	forkSummary map[string]string
	memberTurns map[string]int
	totalTurns  int
	lastStall   string // dedup key (headSeq + errorSignature)
	idleSince   time.Time
	coordParked bool
}

// Manager owns all active/persisted swarms backed by swarms.db, their wake
// router, and the deterministic zero-token stall detector.
type Manager struct {
	opts  Options
	log   *slog.Logger
	store *sqliteStore

	baseCtx   context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once

	mu        sync.Mutex
	config    SwarmConfig
	swarms    map[string]*swarmEntry
	bySession map[string]string // coordinator session_id -> latest swarm_id
}

// NewManager opens swarms.db, reloads persisted swarms, and starts the
// background StallDetector goroutine.
func NewManager(opts Options) (*Manager, error) {
	if strings.TrimSpace(opts.DataDir) == "" && strings.TrimSpace(opts.DBPath) == "" {
		return nil, errors.New("swarm: DataDir is required")
	}
	if opts.StallInterval <= 0 {
		opts.StallInterval = 20 * time.Second
	}
	if opts.StallThreshold <= 0 {
		opts.StallThreshold = 60 * time.Second
	}
	if opts.TurnTimeout <= 0 {
		opts.TurnTimeout = 20 * time.Minute
	}
	if opts.MaxMemberTurns <= 0 {
		opts.MaxMemberTurns = 30
	}
	if opts.MaxSwarmTurns <= 0 {
		opts.MaxSwarmTurns = 120
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	dbPath := strings.TrimSpace(opts.DBPath)
	if dbPath == "" {
		dbPath = SwarmDBPath(opts.DataDir)
	}
	store, err := openSQLiteStore(dbPath)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		opts:      opts,
		log:       log,
		store:     store,
		baseCtx:   ctx,
		cancel:    cancel,
		swarms:    map[string]*swarmEntry{},
		bySession: map[string]string{},
	}
	m.loadConfigFromStore()
	if err := m.loadFromStore(); err != nil {
		_ = store.close()
		cancel()
		return nil, err
	}
	m.wg.Go(m.stallLoop)
	return m, nil
}

func (m *Manager) loadConfigFromStore() {
	cfg, ok, err := m.store.loadConfig()
	if err != nil || !ok {
		return
	}
	m.config = cfg
}

func (m *Manager) normalizeRoleConfig(rc RoleModelConfig) (RoleModelConfig, error) {
	rc.Driver = strings.TrimSpace(rc.Driver)
	rc.Model = strings.TrimSpace(rc.Model)
	rc.Workspace = strings.ToLower(strings.TrimSpace(rc.Workspace))
	rc.Permission = strings.ToLower(strings.TrimSpace(rc.Permission))
	if rc.Driver != "" || strings.HasPrefix(strings.ToLower(rc.Model), "cli:") {
		drv, mod := ParseDriverModel(rc.Driver, rc.Model)
		if drv != DriverDeepAI {
			if _, ok := cliSpecs[drv]; !ok {
				return RoleModelConfig{}, fmt.Errorf("unknown driver %q (supported: deepai, claude, agy, codex, opencode, cursor)", drv)
			}
		} else if mod != "" && m.opts.Host != nil && !m.opts.Host.HasNativeModel(mod) {
			return RoleModelConfig{}, fmt.Errorf("unknown native model %q", mod)
		}
		rc.Driver = drv
		rc.Model = mod
	}
	switch rc.Workspace {
	case "", "inherit", "share", "branch":
	default:
		return RoleModelConfig{}, fmt.Errorf("invalid workspace %q (expected inherit, share, or branch)", rc.Workspace)
	}
	switch rc.Permission {
	case "", PermReadOnly, PermEdit, PermFull:
	default:
		return RoleModelConfig{}, fmt.Errorf("invalid permission %q (expected readonly, edit, or full)", rc.Permission)
	}
	if rc.Permission == PermReadOnly && rc.Driver != "" && !SupportsReadOnlyDriver(rc.Driver) {
		return RoleModelConfig{}, fmt.Errorf("driver %q does not support readonly mode", rc.Driver)
	}
	return rc, nil
}

func (m *Manager) validateConfig(cfg SwarmConfig) (SwarmConfig, error) {
	cfg.CoordinatorModel = strings.TrimSpace(cfg.CoordinatorModel)
	if cfg.CoordinatorModel != "" && m.opts.Host != nil && !m.opts.Host.HasNativeModel(cfg.CoordinatorModel) {
		return SwarmConfig{}, fmt.Errorf("unknown coordinator model %q", cfg.CoordinatorModel)
	}
	var err error
	if cfg.Coding, err = m.normalizeRoleConfig(cfg.Coding); err != nil {
		return SwarmConfig{}, fmt.Errorf("coding: %w", err)
	}
	if cfg.Review, err = m.normalizeRoleConfig(cfg.Review); err != nil {
		return SwarmConfig{}, fmt.Errorf("review: %w", err)
	}
	return cfg, nil
}

func mergeRoleConfig(base, ov RoleModelConfig) RoleModelConfig {
	out := base
	if ov.Driver != "" {
		out.Driver = ov.Driver
		if ov.Model == "" && ov.Driver != base.Driver {
			out.Model = ""
		}
	}
	if ov.Model != "" {
		out.Model = ov.Model
	}
	if ov.Workspace != "" {
		out.Workspace = ov.Workspace
	}
	if ov.Permission != "" {
		out.Permission = ov.Permission
	}
	return out
}

func mergeSwarmConfig(base SwarmConfig, ov *SwarmConfig) SwarmConfig {
	if ov == nil {
		return base
	}
	out := base
	if ov.CoordinatorModel != "" {
		out.CoordinatorModel = ov.CoordinatorModel
	}
	out.Coding = mergeRoleConfig(base.Coding, ov.Coding)
	out.Review = mergeRoleConfig(base.Review, ov.Review)
	return out
}

// GetConfig returns the global default Swarm role-model configuration.
func (m *Manager) GetConfig() SwarmConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.config
}

// SetConfig validates, persists to swarms.db, and replaces the global Swarm configuration.
func (m *Manager) SetConfig(cfg SwarmConfig) (SwarmConfig, error) {
	clean, err := m.validateConfig(cfg)
	if err != nil {
		return SwarmConfig{}, err
	}
	m.mu.Lock()
	if err := m.store.saveConfig(clean); err != nil {
		m.mu.Unlock()
		return SwarmConfig{}, err
	}
	m.config = clean
	m.mu.Unlock()
	return clean, nil
}

// PatchConfig merges non-empty fields onto the global Swarm configuration.
func (m *Manager) PatchConfig(patch SwarmConfig) (SwarmConfig, error) {
	m.mu.Lock()
	merged := mergeSwarmConfig(m.config, &patch)
	m.mu.Unlock()
	return m.SetConfig(merged)
}

// EffectiveConfig returns the merged role-model config for swarmID.
func (m *Manager) EffectiveConfig(swarmID string) SwarmConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	if swarmID == "" {
		return m.config
	}
	e := m.swarms[swarmID]
	if e == nil {
		return m.config
	}
	return mergeSwarmConfig(m.config, e.state.Config)
}

// SetSwarmConfig validates and persists a per-swarm role-model override.
func (m *Manager) SetSwarmConfig(swarmID string, override *SwarmConfig) (*SwarmConfig, error) {
	var clean *SwarmConfig
	if override != nil {
		v, err := m.validateConfig(*override)
		if err != nil {
			return nil, err
		}
		clean = &v
	}
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return nil, ErrSwarmNotFound
	}
	e.state.Config = clean
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return clean, nil
}

// Close cancels all running workers, waits for background goroutines, and closes swarms.db.
func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		m.cancel()
		m.mu.Lock()
		for _, e := range m.swarms {
			for _, fn := range e.cancels {
				fn()
			}
		}
		m.mu.Unlock()
		m.wg.Wait()
		_ = m.store.close()
	})
}

func (m *Manager) worktreesDir() string { return filepath.Join(m.opts.DataDir, "worktrees") }

func (m *Manager) loadFromStore() error {
	loaded, err := m.store.loadAllSwarms()
	if err != nil {
		return err
	}
	for _, item := range loaded {
		st := item.state
		if st == nil || st.ID == "" {
			continue
		}
		if st.Members == nil {
			st.Members = map[string]*MemberState{}
		}
		dirty := false
		for _, mem := range st.Members {
			if mem.Status == StatusWorking {
				mem.Status = StatusStopped
				mem.Activity = ""
				mem.TurnStartedAt = time.Time{}
				dirty = true
			} else if !mem.Killed && mem.LastError != "" && mem.Status == StatusWaiting {
				mem.Status = StatusError
				dirty = true
			}
		}
		if len(item.messages) > 0 && item.messages[len(item.messages)-1].Seq > st.HeadSeq {
			st.HeadSeq = item.messages[len(item.messages)-1].Seq
			dirty = true
		}
		se := &swarmEntry{
			state:       st,
			plan:        item.plan,
			messages:    item.messages,
			workerBusy:  map[string]bool{},
			workerDone:  map[string]chan struct{}{},
			killing:     map[string]bool{},
			pending:     map[string]bool{},
			cancels:     map[string]context.CancelFunc{},
			nativeHist:  map[string][]models.Message{},
			forkSummary: map[string]string{},
			memberTurns: map[string]int{},
		}
		if dirty {
			m.persistStateLocked(se)
		}
		m.swarms[st.ID] = se
		if st.CoordinatorSessionID != "" {
			// Later-created swarms supersede completed ones for the same session.
			if prevID, exists := m.bySession[st.CoordinatorSessionID]; !exists || st.Status == SwarmActive || m.swarms[prevID] == nil || m.swarms[prevID].state.Status != SwarmActive {
				m.bySession[st.CoordinatorSessionID] = st.ID
			}
		}
	}
	return nil
}

func (m *Manager) persistStateLocked(e *swarmEntry) {
	e.state.UpdatedAt = time.Now().UTC()
	if err := m.store.saveSwarm(e.state, e.plan); err != nil {
		m.log.Warn("swarm: persist state failed", "swarm", e.state.ID, "err", err)
	}
}

type edgeMeta struct {
	workDir         string
	disableFindings bool
	completedEdge   bool
	hasReviewerPost bool
}

func hasNewReviewerPostLocked(e *swarmEntry) (bool, int64) {
	var maxSeq int64
	for _, mem := range e.state.Members {
		if IsReadOnlyRole(mem.Role) && mem.Role != "coordinator" && mem.Posts > 0 && mem.LastPostSeq > e.state.LastReviewerObservedSeq {
			if mem.LastPostSeq > maxSeq {
				maxSeq = mem.LastPostSeq
			}
		}
	}
	return maxSeq > 0, maxSeq
}

func edgeMetaLocked(e *swarmEntry, completedEdge bool) edgeMeta {
	meta := edgeMeta{
		workDir:         e.state.WorkDir,
		disableFindings: e.state.DisableFindings,
		completedEdge:   completedEdge,
	}
	if completedEdge {
		hasNew, maxSeq := hasNewReviewerPostLocked(e)
		meta.hasReviewerPost = hasNew
		if hasNew {
			e.state.LastReviewerObservedSeq = maxSeq
		}
	}
	return meta
}

func (m *Manager) publishEdge(botID, coordSessID, kind, swarmID string, payload any, meta edgeMeta) {
	if m.opts.Host == nil {
		return
	}
	m.opts.Host.PublishSwarmEvent(botID, coordSessID, SwarmWireEvent{
		Kind:            kind,
		SwarmID:         swarmID,
		WorkDir:         meta.workDir,
		DisableFindings: meta.disableFindings,
		CompletedEdge:   meta.completedEdge,
		HasReviewerPost: meta.hasReviewerPost,
		Payload:         payload,
	})
}

func (m *Manager) publish(botID, coordSessID string, kind string, swarmID string, payload any) {
	if m.opts.Host == nil {
		return
	}
	var meta edgeMeta
	m.mu.Lock()
	if e := m.swarms[swarmID]; e != nil {
		meta = edgeMetaLocked(e, false)
	}
	m.mu.Unlock()
	m.publishEdge(botID, coordSessID, kind, swarmID, payload, meta)
}

func randomToken(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// SwarmIDForSession returns the latest swarm owned by coordinator sessionID, or "".
func (m *Manager) SwarmIDForSession(sessionID string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bySession[sessionID]
}

// IsSwarmActive reports whether swarmID exists and is currently SwarmActive.
func (m *Manager) IsSwarmActive(swarmID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	return e != nil && e.state.Status == SwarmActive
}

func (m *Manager) markDisableFindings(swarmID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.swarms[swarmID]; e != nil && !e.state.DisableFindings {
		e.state.DisableFindings = true
		m.persistStateLocked(e)
	}
}

// EnsureSwarm returns the existing swarm for coordinatorSessionID or creates a new one.
func (m *Manager) EnsureSwarm(botID, coordinatorSessionID, workDir, title string, disableFindings bool) (*SwarmState, error) {
	return m.ensureSwarm(botID, coordinatorSessionID, workDir, title, disableFindings, false)
}

func (m *Manager) ensureSwarm(botID, coordinatorSessionID, workDir, title string, disableFindings, rotateCompleted bool) (*SwarmState, error) {
	m.mu.Lock()
	if id, ok := m.bySession[coordinatorSessionID]; ok && coordinatorSessionID != "" {
		if e := m.swarms[id]; e != nil {
			if !(rotateCompleted && e.state.Status == SwarmCompleted && !m.hasWorkingMemberLocked(e)) {
				dirty := false
				if title != "" && e.state.Title == "" {
					e.state.Title = strings.TrimSpace(title)
					dirty = true
				}
				if disableFindings && !e.state.DisableFindings {
					e.state.DisableFindings = true
					dirty = true
				}
				if dirty {
					m.persistStateLocked(e)
				}
				out := *e.state
				m.mu.Unlock()
				return &out, nil
			}
			// Preserve monotonic DisableFindings taint across rotated swarms in the same session.
			if e.state.DisableFindings {
				disableFindings = true
			}
		}
	}
	now := time.Now().UTC()
	id := fmt.Sprintf("sw_%s_%s", now.Format("20060102_150405"), randomToken(3))
	st := &SwarmState{
		ID:                   id,
		Title:                strings.TrimSpace(title),
		CoordinatorSessionID: coordinatorSessionID,
		BotID:                botID,
		WorkDir:              workDir,
		Status:               SwarmActive,
		DisableFindings:      disableFindings,
		Channels:             map[string]*ChannelInfo{MainChannel: {Name: MainChannel, Topic: "shared board", CreatedBy: "coordinator", CreatedAt: now}},
		Members: map[string]*MemberState{
			"coordinator": {
				Name:      "coordinator",
				Role:      "coordinator",
				Driver:    DriverDeepAI,
				WorkDir:   workDir,
				SessionID: coordinatorSessionID,
				WakeMode:  WakeMentions,
				Status:    StatusWaiting,
				UpdatedAt: now,
			},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	se := &swarmEntry{
		state:       st,
		workerBusy:  map[string]bool{},
		workerDone:  map[string]chan struct{}{},
		killing:     map[string]bool{},
		pending:     map[string]bool{},
		cancels:     map[string]context.CancelFunc{},
		nativeHist:  map[string][]models.Message{},
		forkSummary: map[string]string{},
		memberTurns: map[string]int{},
	}
	m.persistStateLocked(se)
	m.swarms[id] = se
	if coordinatorSessionID != "" {
		m.bySession[coordinatorSessionID] = id
	}
	out := *st
	snap := m.snapshotLocked(se, 200, 0)
	m.mu.Unlock()

	m.publish(botID, coordinatorSessionID, "swarm_updated", id, snap)
	return &out, nil
}

func isPrivilegedSwarmCaller(caller string) bool {
	c := strings.ToLower(strings.TrimSpace(caller))
	return c == "" || c == "user" || c == "coordinator"
}

func permissionRank(perm string) int {
	switch strings.ToLower(strings.TrimSpace(perm)) {
	case PermReadOnly:
		return 1
	case PermEdit:
		return 2
	case PermFull:
		return 3
	default:
		return 0
	}
}

// FinishSwarm marks a swarm completed, enforcing clean/merged worktrees first.
func (m *Manager) FinishSwarm(swarmID, summary string) error {
	return m.FinishSwarmWithForce(context.Background(), swarmID, "coordinator", summary, false)
}

// FinishSwarmAs marks a swarm completed after verifying caller is coordinator or user.
func (m *Manager) FinishSwarmAs(swarmID, caller, summary string) error {
	return m.FinishSwarmWithForce(context.Background(), swarmID, caller, summary, false)
}

// FinishSwarmWithForce completes a swarm. Unless force is true, it refuses if
// any non-killed isolated git worktree still has uncommitted or unmerged work,
// preventing premature completion before worker branches are merged into work_dir.
func (m *Manager) FinishSwarmWithForce(ctx context.Context, swarmID, caller, summary string, force bool) error {
	if !isPrivilegedSwarmCaller(caller) {
		return fmt.Errorf("%w: %s cannot finish swarm", ErrForbidden, caller)
	}
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	baseDir := e.state.WorkDir
	var isolated []MemberState
	var activeCancels []context.CancelFunc
	var activeDones []chan struct{}
	for name, mem := range e.state.Members {
		if name == "coordinator" || mem.Killed {
			continue
		}
		if mem.WorkspaceMode == "share" || mem.WorkspaceMode == "branch" {
			isolated = append(isolated, *mem)
		}
		if force {
			delete(e.pending, name)
			if fn := e.cancels[name]; fn != nil {
				activeCancels = append(activeCancels, fn)
			}
			if dc := e.workerDone[name]; dc != nil {
				activeDones = append(activeDones, dc)
			}
		} else if e.workerBusy[name] || mem.Status == StatusWorking {
			m.mu.Unlock()
			return fmt.Errorf("cannot finish swarm while member %q is still working (wait for turn completion or pass force=true)", name)
		}
	}
	m.mu.Unlock()

	if !force {
		for i := range isolated {
			if err := CheckWorkspaceClean(ctx, &isolated[i], baseDir); err != nil {
				return fmt.Errorf("cannot finish swarm before landing %s's branch %s into %s: %w",
					isolated[i].Name, isolated[i].Branch, baseDir, err)
			}
		}
	} else {
		for _, fn := range activeCancels {
			fn()
		}
		for _, dc := range activeDones {
			select {
			case <-dc:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	summary = strings.TrimSpace(summary)
	if summary != "" {
		text := summary
		if !strings.HasPrefix(strings.ToLower(text), "[done]") {
			text = "[done] " + text
		}
		// Self-targeted post: mentions inside the final summary must not wake
		// workers whose worktrees are about to be removed.
		_, _ = m.postMessageTarget(swarmID, "coordinator", MainChannel, text, "coordinator")
	}

	for i := range isolated {
		_ = CleanupWorkspace(ctx, &isolated[i], baseDir, force)
	}

	m.mu.Lock()
	e = m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	completedEdge := e.state.Status != SwarmCompleted
	e.state.Status = SwarmCompleted
	e.coordParked = false
	clear(e.nativeHist)
	meta := edgeMetaLocked(e, completedEdge)
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publishEdge(botID, coordSess, "swarm_updated", swarmID, snap, meta)
	return nil
}

// CompleteIfIdle transitions an active swarm to completed when Coordinator has
// delivered a final answer without parking via swarm_wait, no workers are running
// or in an unhandled error state, and no isolated worktrees have unmerged changes.
func (m *Manager) CompleteIfIdle(swarmID string) bool {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil || e.state.Status != SwarmActive || e.state.HeadSeq == 0 || e.coordParked || m.completionBlockedLocked(e) {
		m.mu.Unlock()
		return false
	}
	baseDir := e.state.WorkDir
	var isolated []MemberState
	for name, mem := range e.state.Members {
		if name != "coordinator" && !mem.Killed && (mem.WorkspaceMode == "share" || mem.WorkspaceMode == "branch") {
			isolated = append(isolated, *mem)
		}
	}
	m.mu.Unlock()

	if len(isolated) > 0 {
		chkCtx, cancel := context.WithTimeout(m.baseCtx, 5*time.Second)
		defer cancel()
		for i := range isolated {
			if err := CheckWorkspaceClean(chkCtx, &isolated[i], baseDir); err != nil {
				return false
			}
		}
	}

	m.mu.Lock()
	e = m.swarms[swarmID]
	if e == nil || e.state.Status != SwarmActive || e.coordParked || m.completionBlockedLocked(e) {
		m.mu.Unlock()
		return false
	}
	e.state.Status = SwarmCompleted
	clear(e.nativeHist)
	meta := edgeMetaLocked(e, true)
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	// Remove merged worktrees only after the completed transition is committed,
	// so a failed re-check never leaves an active member without its workdir.
	if len(isolated) > 0 {
		cleanCtx, cancel := context.WithTimeout(m.baseCtx, 5*time.Second)
		defer cancel()
		for i := range isolated {
			_ = CleanupWorkspace(cleanCtx, &isolated[i], baseDir, false)
		}
	}
	m.publishEdge(botID, coordSess, "swarm_updated", swarmID, snap, meta)
	return true
}

// AbortBySession cancels and deletes all swarms owned by coordinator sessionID.
func (m *Manager) AbortBySession(ctx context.Context, sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	var ids []string
	m.mu.Lock()
	for id, e := range m.swarms {
		if e.state.CoordinatorSessionID == sessionID {
			ids = append(ids, id)
		}
	}
	m.mu.Unlock()
	for _, id := range ids {
		m.abortAndDeleteSwarm(ctx, id)
	}
}

// AbortByBot cancels and deletes all swarms owned by botID.
func (m *Manager) AbortByBot(ctx context.Context, botID string) {
	if strings.TrimSpace(botID) == "" {
		return
	}
	var ids []string
	m.mu.Lock()
	for id, e := range m.swarms {
		if e.state.BotID == botID {
			ids = append(ids, id)
		}
	}
	m.mu.Unlock()
	for _, id := range ids {
		m.abortAndDeleteSwarm(ctx, id)
	}
}

func (m *Manager) abortAndDeleteSwarm(ctx context.Context, swarmID string) {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return
	}
	baseDir := e.state.WorkDir
	coordSess := e.state.CoordinatorSessionID
	var cancels []context.CancelFunc
	var dones []chan struct{}
	var isolated []MemberState
	for name, mem := range e.state.Members {
		e.killing[name] = true
		delete(e.pending, name)
		if fn := e.cancels[name]; fn != nil {
			cancels = append(cancels, fn)
		}
		if dc := e.workerDone[name]; dc != nil {
			dones = append(dones, dc)
		}
		if name != "coordinator" && (mem.WorkspaceMode == "share" || mem.WorkspaceMode == "branch") {
			isolated = append(isolated, *mem)
		}
	}
	m.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	for _, dc := range dones {
		select {
		case <-dc:
		case <-ctx.Done():
		}
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range isolated {
		_ = CleanupWorkspace(cleanCtx, &isolated[i], baseDir, true)
	}

	m.mu.Lock()
	delete(m.swarms, swarmID)
	if m.bySession[coordSess] == swarmID {
		delete(m.bySession, coordSess)
	}
	m.mu.Unlock()
	_ = m.store.deleteSwarm(swarmID)
}

// SetTitle updates a swarm's display title.
func (m *Manager) SetTitle(swarmID, title string) error {
	return m.SetTitleAs(swarmID, "coordinator", title)
}

// SetTitleAs updates a swarm's display title after verifying caller is coordinator or user.
func (m *Manager) SetTitleAs(swarmID, caller, title string) error {
	if !isPrivilegedSwarmCaller(caller) {
		return fmt.Errorf("%w: %s cannot set swarm title", ErrForbidden, caller)
	}
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	e.state.Title = strings.TrimSpace(title)
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return nil
}

// SetPlan persists the swarm plan for the Overview tab.
func (m *Manager) SetPlan(swarmID string, plan Plan) error {
	return m.SetPlanAs(swarmID, "coordinator", plan)
}

// SetPlanAs persists the swarm plan after verifying caller is coordinator or user.
func (m *Manager) SetPlanAs(swarmID, caller string, plan Plan) error {
	if !isPrivilegedSwarmCaller(caller) {
		return fmt.Errorf("%w: %s cannot update swarm plan", ErrForbidden, caller)
	}
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	cp := plan
	e.plan = &cp
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return nil
}

// AddMemberRequest configures adding one or a sharded group of agents to a swarm.
type AddMemberRequest struct {
	Name          string
	Role          string
	Driver        string
	Model         string
	Permission    string
	WorkspaceMode string
	Brief         string
	Fork          string
	Tasks         []string
	Count         int
	Channels      []string
	AddedBy       string
}

// AddMember creates a single member, posts its public brief, and wakes it.
func (m *Manager) AddMember(ctx context.Context, swarmID string, req AddMemberRequest) (MemberView, error) {
	req.Tasks = nil
	req.Count = 1
	views, err := m.AddMembers(ctx, swarmID, req)
	if err != nil {
		return MemberView{}, err
	}
	return views[0], nil
}

// AddMembers creates a single member or a sharded group (<name>-1..<name>-k when
// Tasks or Count > 1 is specified), optionally seeding context from Fork.
func (m *Manager) AddMembers(ctx context.Context, swarmID string, req AddMemberRequest) ([]MemberView, error) {
	baseName := strings.ToLower(strings.TrimSpace(req.Name))
	if !ValidMemberName(baseName) {
		return nil, fmt.Errorf("invalid member name %q (lowercase [a-z0-9][a-z0-9_-]{0,23}; cannot be coordinator/all/main/here)", req.Name)
	}
	type spawnTarget struct {
		name  string
		brief string
	}
	var targets []spawnTarget
	baseBrief := strings.TrimSpace(req.Brief)
	switch {
	case len(req.Tasks) > 0:
		if len(req.Tasks) > maxShardedSpawn {
			return nil, fmt.Errorf("too many tasks in one add call (%d > max %d)", len(req.Tasks), maxShardedSpawn)
		}
		for i, sliceTarget := range req.Tasks {
			cname := fmt.Sprintf("%s-%d", baseName, i+1)
			if !ValidMemberName(cname) {
				return nil, fmt.Errorf("invalid sharded member name %q (base name too long)", cname)
			}
			cb := strings.TrimSpace(sliceTarget)
			if baseBrief != "" && cb != "" {
				cb = baseBrief + "\n\nAssigned slice: " + cb
			} else if baseBrief != "" {
				cb = baseBrief
			}
			targets = append(targets, spawnTarget{name: cname, brief: cb})
		}
	case req.Count > 1:
		if req.Count > maxShardedSpawn {
			return nil, fmt.Errorf("n=%d exceeds max %d copies per add call", req.Count, maxShardedSpawn)
		}
		for i := range req.Count {
			cname := fmt.Sprintf("%s-%d", baseName, i+1)
			if !ValidMemberName(cname) {
				return nil, fmt.Errorf("invalid numbered member name %q (base name too long)", cname)
			}
			targets = append(targets, spawnTarget{name: cname, brief: baseBrief})
		}
	default:
		targets = []spawnTarget{{name: baseName, brief: baseBrief}}
	}

	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		role = "worker"
	}
	readOnlyRole := IsReadOnlyRole(role)
	effCfg := m.EffectiveConfig(swarmID)
	roleDef := effCfg.Coding
	if readOnlyRole {
		roleDef = effCfg.Review
	}
	driverArg := strings.TrimSpace(req.Driver)
	modelArg := strings.TrimSpace(req.Model)
	if driverArg == "" && modelArg == "" {
		driverArg = roleDef.Driver
		modelArg = roleDef.Model
	} else if modelArg == "" && roleDef.Driver != "" && NormalizeDriver(driverArg) == roleDef.Driver && roleDef.Model != "" {
		modelArg = roleDef.Model
	}
	explicitWS := strings.ToLower(strings.TrimSpace(req.WorkspaceMode))
	wsMode := cmp.Or(explicitWS, strings.ToLower(strings.TrimSpace(roleDef.Workspace)), "inherit")
	perm := strings.ToLower(strings.TrimSpace(req.Permission))
	if perm == "" && roleDef.Permission != "" {
		perm = roleDef.Permission
	}
	if perm == "" {
		if readOnlyRole {
			perm = PermReadOnly
		} else {
			perm = PermEdit
		}
	}
	if perm != PermReadOnly && perm != PermEdit && perm != PermFull {
		return nil, fmt.Errorf("invalid permission %q (expected readonly, edit, or full)", perm)
	}
	// Parallel writable copies must not edit the same directory concurrently.
	if len(targets) > 1 && perm != PermReadOnly && wsMode == "inherit" {
		if explicitWS == "inherit" {
			return nil, fmt.Errorf("workspace=inherit is not allowed for %d parallel writable members (use share or branch)", len(targets))
		}
		wsMode = "share"
	}

	driver, model := ParseDriverModel(driverArg, modelArg)
	if driver != DriverDeepAI {
		if _, ok := cliSpecs[driver]; !ok {
			return nil, fmt.Errorf("unknown driver %q (supported: deepai, claude, agy, codex, opencode, cursor)", driver)
		}
	} else if model != "" && m.opts.Host != nil && !m.opts.Host.HasNativeModel(model) {
		return nil, fmt.Errorf("unknown native model %q", model)
	}
	if perm == PermReadOnly && !SupportsReadOnlyDriver(driver) {
		return nil, fmt.Errorf("driver %q does not support readonly permission (use deepai, claude, agy, codex, or opencode)", driver)
	}

	addedBy := strings.TrimSpace(req.AddedBy)
	if addedBy == "" {
		addedBy = "coordinator"
	}
	forkFrom := strings.ToLower(strings.TrimSpace(req.Fork))

	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return nil, ErrSwarmNotFound
	}
	if !isPrivilegedSwarmCaller(addedBy) {
		callerMem := e.state.Members[addedBy]
		if callerMem == nil || callerMem.Killed || e.killing[addedBy] {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: caller %q is not an active member", ErrForbidden, addedBy)
		}
		if permissionRank(perm) > permissionRank(callerMem.Permission) {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: %s (permission=%s) cannot add member with permission=%s", ErrForbidden, addedBy, callerMem.Permission, perm)
		}
		if callerMem.WorkspaceMode != "" && callerMem.WorkspaceMode != "inherit" && wsMode == "inherit" && perm != PermReadOnly {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: %s in isolated workspace=%s cannot add writable member with workspace=inherit", ErrForbidden, addedBy, callerMem.WorkspaceMode)
		}
	}
	for _, tgt := range targets {
		if _, exists := e.state.Members[tgt.name]; exists {
			m.mu.Unlock()
			return nil, fmt.Errorf("member %q already exists (killed names cannot be reused)", tgt.name)
		}
	}
	if forkFrom != "" && forkFrom != "coordinator" {
		if e.state.Members[forkFrom] == nil {
			m.mu.Unlock()
			return nil, fmt.Errorf("fork source member %q not found", forkFrom)
		}
	}
	baseDir := e.state.WorkDir
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	m.mu.Unlock()

	if checker, ok := m.opts.Host.(BotDriverChecker); ok {
		if err := checker.CheckBotDriverAllowed(ctx, botID, driver); err != nil {
			return nil, err
		}
	}

	forkDigest := m.buildForkDigest(swarmID, botID, coordSess, forkFrom)

	type provisioned struct {
		name       string
		brief      string
		workDir    string
		writeRoot  string
		branch     string
		baseCommit string
	}
	prov := make([]provisioned, 0, len(targets))
	cleanupProvisioned := func() {
		for _, p := range prov {
			_ = CleanupWorkspace(context.Background(), &MemberState{
				Name: p.name, WorkspaceMode: wsMode, WorkDir: p.workDir, Branch: p.branch,
			}, baseDir, true)
		}
	}
	for _, tgt := range targets {
		wd, wr, br, bc, err := PrepareWorkspace(ctx, baseDir, m.worktreesDir(), swarmID, tgt.name, wsMode)
		if err != nil {
			cleanupProvisioned()
			return nil, err
		}
		prov = append(prov, provisioned{
			name: tgt.name, brief: tgt.brief,
			workDir: wd, writeRoot: wr, branch: br, baseCommit: bc,
		})
	}

	now := time.Now().UTC()
	var chans []string
	defaultCh := MainChannel
	for _, ch := range req.Channels {
		cn := ChannelOf(ch)
		if cn != MainChannel && ValidChannelName(cn) && !slices.Contains(chans, cn) {
			chans = append(chans, cn)
			if defaultCh == MainChannel {
				defaultCh = cn
			}
		}
	}

	m.mu.Lock()
	e = m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		cleanupProvisioned()
		return nil, ErrSwarmNotFound
	}
	for _, p := range prov {
		if _, exists := e.state.Members[p.name]; exists {
			m.mu.Unlock()
			cleanupProvisioned()
			return nil, fmt.Errorf("member %q already exists", p.name)
		}
	}
	if model == "" && driver == DriverDeepAI && m.opts.Host != nil {
		model = m.opts.Host.DefaultNativeModel()
	}
	views := make([]MemberView, 0, len(prov))
	for _, p := range prov {
		mem := &MemberState{
			Name:          p.name,
			Role:          role,
			Driver:        driver,
			Model:         model,
			Permission:    perm,
			WorkspaceMode: wsMode,
			WorkDir:       p.workDir,
			WriteRoot:     p.writeRoot,
			Branch:        p.branch,
			BaseCommit:    p.baseCommit,
			Brief:         p.brief,
			ForkedFrom:    forkFrom,
			MemberToken:   randomToken(18),
			AddedBy:       addedBy,
			Channels:      slices.Clone(chans),
			WakeMode:      WakeMentions,
			Status:        StatusWaiting,
			LastReadSeq:   e.state.HeadSeq,
			UpdatedAt:     now,
		}
		e.state.Members[p.name] = mem
		if forkDigest != "" {
			e.forkSummary[p.name] = forkDigest
		}
		views = append(views, mem.PublicCopy(e.state.HeadSeq))
	}
	e.state.Status = SwarmActive
	if defaultCh != MainChannel && e.state.Channels[defaultCh] == nil {
		e.state.Channels[defaultCh] = &ChannelInfo{Name: defaultCh, CreatedBy: addedBy, CreatedAt: now}
	}
	m.persistStateLocked(e)
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()

	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)

	for _, p := range prov {
		if p.brief != "" {
			_, _ = m.postMessageTarget(swarmID, addedBy, defaultCh, fmt.Sprintf("@%s %s", p.name, p.brief), p.name)
		}
	}
	return views, nil
}

func (m *Manager) buildForkDigest(swarmID, botID, coordSess, forkFrom string) string {
	if forkFrom == "" {
		return ""
	}
	const maxForkBytes = 16 * 1024
	var b strings.Builder
	fmt.Fprintf(&b, "<forked_context from=%q>\n", forkFrom)
	if forkFrom == "coordinator" {
		if hp, ok := m.opts.Host.(CoordinatorHistoryProvider); ok && coordSess != "" {
			msgs := hp.CoordinatorHistory(botID, coordSess)
			start := max(len(msgs)-8, 0)
			for _, msg := range msgs[start:] {
				txt := strings.TrimSpace(msg.Content)
				if txt == "" || (msg.Role != models.RoleHuman && msg.Role != models.RoleAI) {
					continue
				}
				fmt.Fprintf(&b, "[%s] %s\n", msg.Role, models.TruncateBytes(txt, 2500))
			}
		}
	} else {
		entries, _ := m.store.readTranscript(swarmID, forkFrom, 6)
		for _, ent := range entries {
			if ent.Kind != "assistant" && ent.Kind != "prompt" {
				continue
			}
			fmt.Fprintf(&b, "[%s] %s\n", ent.Kind, models.TruncateBytes(strings.TrimSpace(ent.Text), 2500))
		}
	}
	b.WriteString("</forked_context>")
	out := b.String()
	if len(out) > maxForkBytes {
		out = models.TruncateBytes(out, maxForkBytes) + "\n</forked_context>"
	}
	return out
}

// SwitchModel changes a waiting/stopped member's model or driver.
func (m *Manager) SwitchModel(swarmID, memberName, driver, model string) (MemberView, error) {
	return m.SwitchModelAs(swarmID, "user", memberName, driver, model)
}

// SwitchModelAs changes a waiting/stopped member's model or driver after
// verifying caller ownership. Non-privileged members cannot switch execution
// drivers across sandbox boundaries.
func (m *Manager) SwitchModelAs(swarmID, caller, memberName, driver, model string) (MemberView, error) {
	drv, mod := ParseDriverModel(driver, model)
	if drv != DriverDeepAI {
		if _, ok := cliSpecs[drv]; !ok {
			return MemberView{}, fmt.Errorf("unknown driver %q", drv)
		}
	} else if mod != "" && m.opts.Host != nil && !m.opts.Host.HasNativeModel(mod) {
		return MemberView{}, fmt.Errorf("unknown native model %q", mod)
	}

	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return MemberView{}, ErrSwarmNotFound
	}
	mem := e.state.Members[memberName]
	if mem == nil {
		m.mu.Unlock()
		return MemberView{}, ErrMemberNotFound
	}
	botID := e.state.BotID
	curDriver := mem.Driver
	curPerm := mem.Permission
	m.mu.Unlock()

	if curPerm == PermReadOnly && !SupportsReadOnlyDriver(drv) {
		return MemberView{}, fmt.Errorf("driver %q does not support readonly permission", drv)
	}
	if !isPrivilegedSwarmCaller(caller) && drv != curDriver {
		return MemberView{}, fmt.Errorf("%w: %s cannot switch execution driver from %s to %s", ErrForbidden, caller, curDriver, drv)
	}
	if drv != curDriver {
		if checker, ok := m.opts.Host.(BotDriverChecker); ok {
			if err := checker.CheckBotDriverAllowed(context.Background(), botID, drv); err != nil {
				return MemberView{}, err
			}
		}
	}

	m.mu.Lock()
	e = m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return MemberView{}, ErrSwarmNotFound
	}
	mem = e.state.Members[memberName]
	if mem == nil {
		m.mu.Unlock()
		return MemberView{}, ErrMemberNotFound
	}
	if !isPrivilegedSwarmCaller(caller) {
		callerMem := e.state.Members[caller]
		if callerMem == nil || callerMem.Killed || e.killing[caller] {
			m.mu.Unlock()
			return MemberView{}, fmt.Errorf("%w: caller %q is not an active member", ErrForbidden, caller)
		}
		if caller != memberName && mem.AddedBy != caller {
			m.mu.Unlock()
			return MemberView{}, fmt.Errorf("%w: %s cannot switch model of %s", ErrForbidden, caller, memberName)
		}
	}
	if mem.Killed || e.killing[memberName] {
		m.mu.Unlock()
		return MemberView{}, fmt.Errorf("member %q is killed", memberName)
	}
	if mem.Status == StatusWorking || e.workerBusy[memberName] {
		m.mu.Unlock()
		return MemberView{}, fmt.Errorf("member %q is currently working; wait for it to stop first", memberName)
	}
	driverChanged := drv != mem.Driver
	if driverChanged {
		mem.ExternalSessionID = ""
		mem.Driver = drv
		mem.BriefSent = false
		delete(e.nativeHist, memberName)
	}
	if mod == "" && drv == DriverDeepAI && m.opts.Host != nil {
		mod = m.opts.Host.DefaultNativeModel()
	}
	mem.Model = mod
	mem.LastError = ""
	mem.ErrorKind = ""
	if mem.Status == StatusError {
		mem.Status = StatusWaiting
	}
	mem.UpdatedAt = time.Now().UTC()
	m.persistStateLocked(e)
	if driverChanged {
		_ = m.store.saveMemberHistory(swarmID, memberName, nil)
	}
	view := mem.PublicCopy(e.state.HeadSeq)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return view, nil
}

// ResumeMemberAs resets turn budget pause for a specific member or "all" (coordinator/user only),
// and optionally posts a wakeup message to resume multi-round iteration.
func (m *Manager) ResumeMemberAs(swarmID, caller, target, brief string) (string, error) {
	if !isPrivilegedSwarmCaller(caller) {
		return "", fmt.Errorf("%w: %s cannot reset turn budgets", ErrForbidden, caller)
	}
	target = strings.ToLower(strings.TrimSpace(target))
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return "", ErrSwarmNotFound
	}
	now := time.Now().UTC()
	var resumed []string
	if target == "" || target == "all" {
		e.totalTurns = 0
		clear(e.memberTurns)
		for name, mem := range e.state.Members {
			if name == "coordinator" || mem.Killed {
				continue
			}
			if mem.ErrorKind == "budget" {
				mem.Status = StatusWaiting
				mem.ErrorKind = ""
				mem.LastError = ""
				mem.UpdatedAt = now
			}
			resumed = append(resumed, name)
		}
	} else {
		mem := e.state.Members[target]
		if mem == nil {
			m.mu.Unlock()
			return "", ErrMemberNotFound
		}
		if mem.Killed {
			m.mu.Unlock()
			return "", fmt.Errorf("member %q is killed", target)
		}
		e.totalTurns = max(e.totalTurns-e.memberTurns[target], 0)
		delete(e.memberTurns, target)
		if mem.ErrorKind == "budget" {
			mem.Status = StatusWaiting
			mem.ErrorKind = ""
			mem.LastError = ""
			mem.UpdatedAt = now
		}
		resumed = append(resumed, target)
	}
	slices.Sort(resumed)
	e.state.Status = SwarmActive
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)

	if msg := strings.TrimSpace(brief); msg != "" {
		mention := "@all"
		if target != "" && target != "all" {
			mention = "@" + target
		}
		_, _ = m.PostMessage(swarmID, "coordinator", MainChannel, mention+" "+msg)
	}
	return fmt.Sprintf("reset turn budget for: %s", strings.Join(resumed, ", ")), nil
}

// KillMember terminates a member (enforcing ownership) and cleans up its isolated worktree.
func (m *Manager) KillMember(ctx context.Context, swarmID, caller, target string, force bool) error {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	mem := e.state.Members[target]
	if mem == nil {
		m.mu.Unlock()
		return ErrMemberNotFound
	}
	if target == "coordinator" {
		m.mu.Unlock()
		return errors.New("cannot kill coordinator")
	}
	if !isPrivilegedSwarmCaller(caller) && mem.AddedBy != caller {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s cannot kill %s (added by %s)", ErrForbidden, caller, target, mem.AddedBy)
	}
	if mem.Killed {
		m.mu.Unlock()
		return nil
	}
	if e.killing[target] {
		m.mu.Unlock()
		return fmt.Errorf("member %q is already being killed", target)
	}
	e.killing[target] = true
	baseDir := e.state.WorkDir
	memCopy := *mem
	cancelFn := e.cancels[target]
	doneCh := e.workerDone[target]
	m.mu.Unlock()

	abortKill := func() {
		m.mu.Lock()
		if cur := m.swarms[swarmID]; cur != nil {
			delete(cur.killing, target)
		}
		m.mu.Unlock()
	}

	if !force {
		if err := CheckWorkspaceClean(ctx, &memCopy, baseDir); err != nil {
			abortKill()
			return err
		}
	}

	if cancelFn != nil {
		cancelFn()
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-ctx.Done():
			abortKill()
			return ctx.Err()
		}
	}
	if err := CleanupWorkspace(ctx, &memCopy, baseDir, force); err != nil {
		abortKill()
		return err
	}

	m.mu.Lock()
	e = m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return nil
	}
	delete(e.killing, target)
	if fn := e.cancels[target]; fn != nil {
		fn()
	}
	delete(e.cancels, target)
	delete(e.pending, target)
	delete(e.nativeHist, target)
	delete(e.forkSummary, target)
	if cur := e.state.Members[target]; cur != nil {
		cur.Killed = true
		cur.Status = StatusKilled
		cur.Activity = ""
		cur.TurnStartedAt = time.Time{}
		cur.MemberToken = ""
		cur.UpdatedAt = time.Now().UTC()
	}
	m.persistStateLocked(e)
	_ = m.store.saveMemberHistory(swarmID, target, nil)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return nil
}

// KillAll terminates all non-coordinator members in a swarm.
func (m *Manager) KillAll(ctx context.Context, swarmID string, force bool) error {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return ErrSwarmNotFound
	}
	var targets []string
	for name, mem := range e.state.Members {
		if name != "coordinator" && !mem.Killed {
			targets = append(targets, name)
		}
	}
	m.mu.Unlock()
	var errs []error
	for _, name := range targets {
		if err := m.KillMember(ctx, swarmID, "user", name, force); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ChannelOp handles create/subscribe/unsubscribe/archive/list channel operations.
func (m *Manager) ChannelOp(swarmID, caller, op, channel, topic string, members []string) (string, error) {
	op = strings.ToLower(strings.TrimSpace(op))
	ch := ChannelOf(channel)
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return "", ErrSwarmNotFound
	}
	if !isPrivilegedSwarmCaller(caller) {
		cm := e.state.Members[caller]
		if cm == nil || cm.Killed || e.killing[caller] {
			m.mu.Unlock()
			return "", fmt.Errorf("%w: caller %q is not an active member", ErrForbidden, caller)
		}
	}
	if e.state.Channels == nil {
		e.state.Channels = map[string]*ChannelInfo{MainChannel: {Name: MainChannel, Topic: "shared board", CreatedAt: e.state.CreatedAt}}
	}
	switch op {
	case "list":
		names := slices.Sorted(maps.Keys(e.state.Channels))
		var b strings.Builder
		for _, n := range names {
			ci := e.state.Channels[n]
			state := "open"
			if ci.Archived {
				state = "archived"
			}
			fmt.Fprintf(&b, "- #%s (%s) %s\n", n, state, ci.Topic)
		}
		m.mu.Unlock()
		return b.String(), nil
	case "create":
		if !ValidChannelName(ch) {
			m.mu.Unlock()
			return "", fmt.Errorf("invalid channel name %q", channel)
		}
		if e.state.Channels[ch] != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("channel #%s already exists", ch)
		}
		e.state.Channels[ch] = &ChannelInfo{Name: ch, Topic: strings.TrimSpace(topic), CreatedBy: caller, CreatedAt: time.Now().UTC()}
	case "archive":
		ci := e.state.Channels[ch]
		if ch == MainChannel || ci == nil {
			m.mu.Unlock()
			return "", fmt.Errorf("cannot archive channel #%s", ch)
		}
		if !isPrivilegedSwarmCaller(caller) && ci.CreatedBy != caller {
			m.mu.Unlock()
			return "", fmt.Errorf("%w: %s cannot archive channel #%s", ErrForbidden, caller, ch)
		}
		ci.Archived = true
	case "subscribe", "unsubscribe":
		ci := e.state.Channels[ch]
		if ch == MainChannel || ci == nil {
			m.mu.Unlock()
			return "", fmt.Errorf("unknown channel #%s", ch)
		}
		targets := members
		if len(targets) == 0 && !isPrivilegedSwarmCaller(caller) {
			targets = []string{caller}
		}
		for _, raw := range targets {
			name := strings.ToLower(strings.TrimSpace(raw))
			if !isPrivilegedSwarmCaller(caller) && name != caller && ci.CreatedBy != caller {
				m.mu.Unlock()
				return "", fmt.Errorf("%w: %s cannot modify channel subscriptions of %s", ErrForbidden, caller, name)
			}
			mem := e.state.Members[name]
			if mem == nil {
				continue
			}
			if op == "subscribe" && !slices.Contains(mem.Channels, ch) {
				mem.Channels = append(slices.Clone(mem.Channels), ch)
			} else if op == "unsubscribe" {
				next := make([]string, 0, len(mem.Channels))
				for _, s := range mem.Channels {
					if s != ch {
						next = append(next, s)
					}
				}
				mem.Channels = next
			}
		}
	default:
		m.mu.Unlock()
		return "", fmt.Errorf("unknown channel op %q", op)
	}
	ctrl := &ChannelControl{Op: op, Channel: ch, Topic: strings.TrimSpace(topic), Members: members}
	e.state.HeadSeq++
	msg := BoardMessage{
		Seq:     e.state.HeadSeq,
		Agent:   caller,
		Channel: MainChannel,
		Text:    fmt.Sprintf("[channel %s] #%s", op, ch),
		Time:    time.Now().UTC(),
		Control: ctrl,
	}
	e.messages = append(e.messages, msg)
	if err := m.store.appendMessage(swarmID, msg); err != nil {
		m.log.Warn("swarm: persist channel control message failed", "swarm", swarmID, "err", err)
	}
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()
	m.publish(botID, coordSess, "swarm_message", swarmID, map[string]any{"swarm_id": swarmID, "message": msg})
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return fmt.Sprintf("channel %s #%s ok", op, ch), nil
}

// PostMessage appends a post to swarms.db, updates stats, broadcasts SSE,
// and triggers WakeRouter for matching members (outside locks).
func (m *Manager) PostMessage(swarmID, agentName, channel, text string) (BoardMessage, error) {
	return m.postMessageTarget(swarmID, agentName, channel, text, "")
}

func (m *Manager) postMessageTarget(swarmID, agentName, channel, text, exclusiveTarget string) (BoardMessage, error) {
	text = capBoardText(strings.TrimSpace(text))
	if text == "" {
		return BoardMessage{}, errors.New("message text is required")
	}
	ch := ChannelOf(channel)

	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return BoardMessage{}, ErrSwarmNotFound
	}
	if poster := e.state.Members[agentName]; poster != nil && (poster.Killed || e.killing[agentName]) {
		m.mu.Unlock()
		return BoardMessage{}, fmt.Errorf("%w: member %q is killed", ErrForbidden, agentName)
	}
	if ch != MainChannel {
		if ci := e.state.Channels[ch]; ci != nil && ci.Archived {
			m.mu.Unlock()
			return BoardMessage{}, fmt.Errorf("channel #%s is archived", ch)
		}
	}
	var direct []string
	var all bool
	var chanMentions []string
	if exclusiveTarget != "" {
		direct = []string{exclusiveTarget}
	} else {
		memberNames := slices.Sorted(maps.Keys(e.state.Members))
		direct, all, chanMentions = MentionsOf(text, memberNames)
	}
	now := time.Now().UTC()
	e.state.HeadSeq++
	msg := BoardMessage{
		Seq:      e.state.HeadSeq,
		Agent:    agentName,
		Channel:  ch,
		Text:     text,
		Time:     now,
		Mentions: direct,
		All:      all,
		Channels: chanMentions,
	}
	if err := m.store.appendMessage(swarmID, msg); err != nil {
		e.state.HeadSeq--
		m.mu.Unlock()
		return BoardMessage{}, fmt.Errorf("persist board message: %w", err)
	}
	e.messages = append(e.messages, msg)
	if mem := e.state.Members[agentName]; mem != nil {
		mem.Posts++
		mem.LastPostSeq = msg.Seq
		mem.LastPostTime = now
		if mem.LastReadSeq < msg.Seq {
			mem.LastReadSeq = msg.Seq
		}
		mem.UpdatedAt = now
	}
	if agentName == "user" {
		e.totalTurns = 0
		clear(e.memberTurns)
	}
	e.idleSince = time.Time{}
	e.lastStall = ""

	botID, coordSess, disableFindings := e.state.BotID, e.state.CoordinatorSessionID, e.state.DisableFindings
	type workerStart struct {
		name   string
		doneCh chan struct{}
	}
	var wakeWorkers []workerStart
	var budgetAlerts []Alert
	var wakeCoord bool
	for name, mem := range e.state.Members {
		if mem.Killed || e.killing[name] || name == agentName {
			continue
		}
		mentionsOnly := mem.WakeMode != WakeAny
		if !MemberMatchesWake(mem, msg, mentionsOnly) {
			continue
		}
		if name == "coordinator" {
			if agentName != "coordinator" && agentName != "user" {
				wakeCoord = true
			}
			continue
		}
		if e.totalTurns >= m.opts.MaxSwarmTurns || e.memberTurns[name] >= m.opts.MaxMemberTurns {
			reason := fmt.Sprintf("turn budget reached (%d/%d member, %d/%d swarm); paused automatic wake for %s",
				e.memberTurns[name], m.opts.MaxMemberTurns, e.totalTurns, m.opts.MaxSwarmTurns, name)
			if mem.ErrorKind != "budget" {
				mem.Status = StatusError
				mem.ErrorKind = "budget"
				mem.LastError = reason
				mem.UpdatedAt = now
				budgetAlerts = append(budgetAlerts, Alert{
					ID:        fmt.Sprintf("budget-%s-%d", name, msg.Seq),
					SwarmID:   swarmID,
					Kind:      "budget",
					Member:    name,
					Text:      reason,
					Timestamp: now,
				})
				wakeCoord = true
			}
			continue
		}
		if e.workerBusy[name] {
			e.pending[name] = true
		} else {
			doneCh := make(chan struct{})
			e.workerBusy[name] = true
			e.workerDone[name] = doneCh
			mem.Status = StatusWorking
			mem.Activity = "starting turn..."
			mem.TurnStartedAt = now
			mem.LastError = ""
			mem.ErrorKind = ""
			mem.UpdatedAt = now
			wakeWorkers = append(wakeWorkers, workerStart{name: name, doneCh: doneCh})
		}
	}

	var completedEdge bool
	if len(wakeWorkers) > 0 && isPrivilegedSwarmCaller(agentName) && e.state.Status == SwarmCompleted {
		e.state.Status = SwarmActive
	} else if agentName == "coordinator" && strings.HasPrefix(strings.ToLower(text), "[done]") && len(wakeWorkers) == 0 && !m.completionBlockedLocked(e) && !m.hasIsolatedMembersLocked(e) {
		completedEdge = e.state.Status != SwarmCompleted
		e.state.Status = SwarmCompleted
		clear(e.nativeHist)
	}

	meta := edgeMetaLocked(e, completedEdge)
	m.persistStateLocked(e)
	snap := m.snapshotLocked(e, 200, 0)
	m.mu.Unlock()

	msgMeta := meta
	msgMeta.completedEdge = false
	msgMeta.hasReviewerPost = false
	m.publishEdge(botID, coordSess, "swarm_message", swarmID, map[string]any{"swarm_id": swarmID, "message": msg}, msgMeta)
	m.publishEdge(botID, coordSess, "swarm_updated", swarmID, snap, meta)
	for _, al := range budgetAlerts {
		m.publish(botID, coordSess, "swarm_alert", swarmID, al)
	}

	for _, ws := range wakeWorkers {
		m.wg.Go(func() { m.runWorkerLoop(swarmID, ws.name, ws.doneCh) })
	}
	if wakeCoord && m.opts.Host != nil {
		prompt := fmt.Sprintf("<swarm_wakeup swarm_id=%q>\nNew post #%d [%s] from %s:\n%s\n\nUse read_board/swarm tools to review consensus, drive another round if issues remain, or merge worktrees and call swarm{action:\"finish\"} when verified.\n</swarm_wakeup>", swarmID, msg.Seq, ch, msg.Agent, msg.Text)
		wakeCtx := findings.WithDisableFindings(m.baseCtx, disableFindings)
		go func() {
			if err := m.opts.Host.WakeCoordinator(wakeCtx, botID, coordSess, prompt); err != nil {
				m.log.Warn("swarm: wake coordinator failed", "swarm", swarmID, "err", err)
			}
		}()
	}
	return msg, nil
}

func (m *Manager) hasWorkingMemberLocked(e *swarmEntry) bool {
	for name, mem := range e.state.Members {
		if name != "coordinator" && !mem.Killed && (mem.Status == StatusWorking || e.workerBusy[name]) {
			return true
		}
	}
	return false
}

// completionBlockedLocked is the shared automatic-completion gate: no member
// is running, queued for another turn, or parked in an unhandled error.
func (m *Manager) completionBlockedLocked(e *swarmEntry) bool {
	if m.hasWorkingMemberLocked(e) {
		return true
	}
	for name, mem := range e.state.Members {
		if name != "coordinator" && !mem.Killed && (mem.Status == StatusError || e.pending[name]) {
			return true
		}
	}
	return false
}

func (m *Manager) hasIsolatedMembersLocked(e *swarmEntry) bool {
	for name, mem := range e.state.Members {
		if name != "coordinator" && !mem.Killed && (mem.WorkspaceMode == "share" || mem.WorkspaceMode == "branch") {
			return true
		}
	}
	return false
}

// BoardText renders the public board as "[agent#channel] text" lines for the
// findings observer, skipping control messages and stopping at maxBytes.
func (m *Manager) BoardText(swarmID string, maxBytes int) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return "", ErrSwarmNotFound
	}
	var b strings.Builder
	for _, msg := range e.messages {
		if msg.Control != nil || strings.TrimSpace(msg.Text) == "" {
			continue
		}
		fmt.Fprintf(&b, "[%s#%s] %s\n", msg.Agent, ChannelOf(msg.Channel), msg.Text)
		if maxBytes > 0 && b.Len() >= maxBytes {
			break
		}
	}
	return b.String(), nil
}

// ReadBoard reads visible posts after since and updates the caller's read cursor
// (unless reader is "" for non-mutating external HTTP observation).
func (m *Manager) ReadBoard(swarmID, reader string, since int64, limit int, channel string) ([]BoardMessage, int64, string, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return nil, 0, "", ErrSwarmNotFound
	}
	var mem *MemberState
	if reader != "" {
		mem = e.state.Members[reader]
	}
	var out []BoardMessage
	filterCh := strings.TrimSpace(strings.ToLower(channel))
	for _, msg := range e.messages {
		if msg.Seq <= since {
			continue
		}
		if filterCh != "" && filterCh != AllChannels && ChannelOf(msg.Channel) != filterCh {
			continue
		}
		if mem != nil && !MemberSees(mem.Role, mem.Channels, msg.Channel) {
			continue
		}
		out = append(out, msg)
		if len(out) >= limit {
			break
		}
	}
	if mem != nil && len(out) > 0 {
		last := out[len(out)-1].Seq
		if last > mem.LastReadSeq {
			mem.LastReadSeq = last
			m.persistStateLocked(e)
		}
	}
	return out, e.state.HeadSeq, m.statusTableLocked(e), nil
}

// CheckWait checks for already-arrived matching messages after since.
// If none exist, parks the member in StatusWaiting and returns parked=true.
func (m *Manager) CheckWait(swarmID, memberName string, since int64, mentionsOnly bool) (msgs []BoardMessage, parked bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return nil, false, ErrSwarmNotFound
	}
	mem := e.state.Members[memberName]
	if mem == nil {
		return nil, false, ErrMemberNotFound
	}
	if mem.Killed || e.killing[memberName] {
		return nil, false, fmt.Errorf("%w: member %q is killed", ErrForbidden, memberName)
	}
	for _, msg := range e.messages {
		if msg.Seq <= since {
			continue
		}
		if MemberMatchesWake(mem, msg, mentionsOnly) {
			msgs = append(msgs, msg)
		}
	}
	if len(msgs) > 0 {
		last := msgs[len(msgs)-1].Seq
		if last > mem.LastReadSeq {
			mem.LastReadSeq = last
		}
		m.persistStateLocked(e)
		return msgs, false, nil
	}
	if mentionsOnly {
		mem.WakeMode = WakeMentions
	} else {
		mem.WakeMode = WakeAny
	}
	mem.ParkedSinceSeq = since
	mem.Status = StatusWaiting
	mem.Activity = ""
	mem.TurnStartedAt = time.Time{}
	mem.UpdatedAt = time.Now().UTC()
	if memberName == "coordinator" {
		e.coordParked = true
	}
	m.persistStateLocked(e)
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 200, 0)
	go m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
	return nil, true, nil
}

func formatInitialWorkerBanner(mem MemberState, forkCtx string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are swarm member %q (role=%s, permission=%s, work_dir=%s, branch=%s).\n",
		mem.Name, mem.Role, mem.Permission, mem.WorkDir, mem.Branch)
	if mem.Brief != "" {
		fmt.Fprintf(&b, "Your assigned brief: %s\n", mem.Brief)
	}
	if IsReadOnlyRole(mem.Role) || mem.Permission == PermReadOnly {
		b.WriteString("Collaboration protocol (reviewer/critic/specialist): inspect actual code/commits and peer proposals critically. Bounce concrete file:line defects or counter-arguments directly back to @<author> across rounds via post_message; endorse @coordinator [verified] only when all blocking/medium issues are resolved.\n")
	} else {
		if mem.Branch != "" {
			b.WriteString("Workspace protocol: commit verified edits on your isolated git branch (git add && git commit) before requesting review so peers and @coordinator can inspect and merge your commits.\n")
		}
		b.WriteString("Collaboration protocol (author/worker): check the Active swarm roster below. When a reviewer/critic/verifier peer is on the roster, hand off to @<reviewer> via post_message and iterate through fix rounds until verified before reporting @coordinator [done]. Call swarm_wait when finished with your step.\n")
	}
	if forkCtx != "" {
		b.WriteByte('\n')
		b.WriteString(forkCtx)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	return b.String()
}

func (m *Manager) runWorkerLoop(swarmID, memberName string, doneCh chan struct{}) {
	defer func() {
		m.mu.Lock()
		if e := m.swarms[swarmID]; e != nil && e.workerDone[memberName] == doneCh {
			delete(e.workerBusy, memberName)
			delete(e.workerDone, memberName)
		}
		m.mu.Unlock()
		if doneCh != nil {
			close(doneCh)
		}
	}()
	for {
		m.mu.Lock()
		e := m.swarms[swarmID]
		if e == nil {
			m.mu.Unlock()
			return
		}
		mem := e.state.Members[memberName]
		if mem == nil || mem.Killed || e.killing[memberName] {
			if e.workerDone[memberName] == doneCh {
				delete(e.workerBusy, memberName)
				delete(e.workerDone, memberName)
			}
			delete(e.pending, memberName)
			m.mu.Unlock()
			return
		}
		delete(e.pending, memberName)
		if e.totalTurns >= m.opts.MaxSwarmTurns || e.memberTurns[memberName] >= m.opts.MaxMemberTurns {
			reason := fmt.Sprintf("turn budget reached (%d/%d member, %d/%d swarm); paused %s",
				e.memberTurns[memberName], m.opts.MaxMemberTurns, e.totalTurns, m.opts.MaxSwarmTurns, memberName)
			nowBudget := time.Now().UTC()
			mem.Status = StatusError
			mem.ErrorKind = "budget"
			mem.LastError = reason
			mem.Activity = ""
			mem.TurnStartedAt = time.Time{}
			mem.UpdatedAt = nowBudget
			if e.workerDone[memberName] == doneCh {
				delete(e.workerBusy, memberName)
				delete(e.workerDone, memberName)
			}
			m.persistStateLocked(e)
			botID, coordSess, disableFindings := e.state.BotID, e.state.CoordinatorSessionID, e.state.DisableFindings
			snap := m.snapshotLocked(e, 200, 0)
			m.mu.Unlock()
			m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
			m.publish(botID, coordSess, "swarm_alert", swarmID, Alert{
				ID:        fmt.Sprintf("budget-%s-%d", memberName, nowBudget.Unix()),
				SwarmID:   swarmID,
				Kind:      "budget",
				Member:    memberName,
				Text:      reason,
				Timestamp: nowBudget,
			})
			if m.opts.Host != nil {
				prompt := fmt.Sprintf("<swarm_budget swarm_id=%q member=%q>%s. Call swarm{action:\"resume\", name:%q} to grant more turns if iteration is progressing, or finish/ask the user.</swarm_budget>", swarmID, memberName, reason, memberName)
				wakeCtx := findings.WithDisableFindings(m.baseCtx, disableFindings)
				go func() {
					_ = m.opts.Host.WakeCoordinator(wakeCtx, botID, coordSess, prompt)
				}()
			}
			return
		}
		e.memberTurns[memberName]++
		e.totalTurns++
		ctx, cancel := context.WithTimeout(m.baseCtx, m.opts.TurnTimeout)
		e.cancels[memberName] = cancel
		nowStart := time.Now().UTC()
		mem.Status = StatusWorking
		if mem.TurnStartedAt.IsZero() {
			mem.TurnStartedAt = nowStart
		}
		mem.LastError = ""
		mem.ErrorKind = ""
		mem.UpdatedAt = nowStart
		memSnap := *mem
		memSnap.Channels = slices.Clone(mem.Channels)
		baseDir := e.state.WorkDir
		botID, coordSess, disableFindings := e.state.BotID, e.state.CoordinatorSessionID, e.state.DisableFindings
		prePosts := mem.Posts
		allMsgs := slices.Clone(e.messages)
		peers := map[string]*MemberState{}
		for k, v := range e.state.Members {
			cp := *v
			cp.Channels = slices.Clone(v.Channels)
			peers[k] = &cp
		}
		var unread []BoardMessage
		for _, msg := range e.messages {
			if msg.Seq <= mem.LastReadSeq {
				continue
			}
			if MemberSees(mem.Role, mem.Channels, msg.Channel) {
				unread = append(unread, msg)
			}
		}
		batchMaxSeq := mem.LastReadSeq
		if len(allMsgs) > 0 && allMsgs[len(allMsgs)-1].Seq > batchMaxSeq {
			batchMaxSeq = allMsgs[len(allMsgs)-1].Seq
		}
		m.persistStateLocked(e)
		hist := slices.Clone(e.nativeHist[memberName])
		forkCtx := e.forkSummary[memberName]
		m.mu.Unlock()

		// Lazy-load persisted native history from swarms.db on first turn after restart/reopen.
		if memSnap.Driver == DriverDeepAI && len(hist) == 0 {
			if dbHist, herr := m.store.loadMemberHistory(swarmID, memberName); herr == nil && len(dbHist) > 0 {
				hist = dbHist
			}
		}

		var runErr error
		var replyText string
		var newExtSID string
		var nextHist []models.Message
		var steps int

		if memSnap.Driver == DriverDeepAI {
			if m.opts.Host == nil {
				runErr = errors.New("native deepai host unavailable")
			} else {
				inbox := formatBoardSliceForPrompt(unread, allMsgs, peers, &memSnap)
				if !memSnap.BriefSent || len(hist) == 0 {
					inbox = formatInitialWorkerBanner(memSnap, forkCtx) + inbox
				}
				_ = m.store.appendTranscript(swarmID, memberName, TranscriptEntry{
					Time: time.Now().UTC(), Kind: "prompt", Title: "turn", Text: inbox, Driver: DriverDeepAI, Model: memSnap.Model,
				})
				nextHist = append(hist, models.Message{
					ID: "sw_" + randomToken(6), SessionID: swarmID + ":" + memberName,
					Role: models.RoleHuman, Content: inbox, CreatedAt: time.Now().UTC(),
				})
				res, err := m.opts.Host.RunNativeWorkerTurn(ctx, NativeTurnRequest{
					SwarmID:         swarmID,
					MemberName:      memberName,
					SessionID:       swarmID + ":" + memberName,
					BotID:           botID,
					Model:           memSnap.Model,
					Permission:      memSnap.Permission,
					WorkDir:         memSnap.WorkDir,
					WriteRoot:       memSnap.WriteRoot,
					SystemPrompt:    workerSystemPrompt(memSnap),
					Prompt:          inbox,
					History:         nextHist,
					ExtraTools:      m.ToolsForMember(swarmID, memberName),
					DisableFindings: disableFindings,
					OnActivity: func(act string) {
						m.setMemberActivity(swarmID, memberName, act)
					},
				})
				nextHist = res.Messages
				replyText = res.FinalOutput
				steps = res.Steps
				runErr = err
			}
		} else {
			replyText, newExtSID, runErr = m.executeCLITurn(ctx, swarmID, &memSnap, forkCtx, unread, allMsgs, peers, baseDir)
		}
		cancel()

		if runErr != nil {
			_ = m.store.appendTranscript(swarmID, memberName, TranscriptEntry{
				Time: time.Now().UTC(), Kind: "error", Title: "turn error", Text: runErr.Error(), Driver: memSnap.Driver, Model: memSnap.Model,
			})
		} else if strings.TrimSpace(replyText) != "" {
			_ = m.store.appendTranscript(swarmID, memberName, TranscriptEntry{
				Time: time.Now().UTC(), Kind: "assistant", Title: "output", Text: replyText, Driver: memSnap.Driver, Model: memSnap.Model,
			})
		}

		// Commit turn progress & check whether outbox auto-relay is needed BEFORE
		// clearing workerBusy so no concurrent second turn can race the auto-relay post.
		m.mu.Lock()
		e = m.swarms[swarmID]
		if e == nil {
			m.mu.Unlock()
			return
		}
		delete(e.cancels, memberName)
		mem = e.state.Members[memberName]
		isDead := mem == nil || mem.Killed || e.killing[memberName]
		needRelay := false
		var persistHist []models.Message
		if mem != nil {
			if steps > 0 {
				mem.Steps += steps
			} else {
				mem.Steps++
			}
			if !isDead && newExtSID != "" && mem.Driver == memSnap.Driver {
				mem.ExternalSessionID = newExtSID
			}
			if !isDead && runErr == nil {
				mem.BriefSent = true
				delete(e.forkSummary, memberName)
				if batchMaxSeq > mem.LastReadSeq {
					mem.LastReadSeq = batchMaxSeq
				}
				if len(nextHist) > 0 && mem.Driver == DriverDeepAI {
					e.nativeHist[memberName] = nextHist
					persistHist = nextHist
				}
				needRelay = mem.Posts == prePosts && strings.TrimSpace(replyText) != ""
			}
		}
		m.mu.Unlock()

		if len(persistHist) > 0 {
			_ = m.store.saveMemberHistory(swarmID, memberName, persistHist)
		}

		// Outbox auto-relay executes while workerBusy[memberName] is still true.
		if needRelay {
			defaultCh := MainChannel
			if len(memSnap.Channels) > 0 {
				defaultCh = memSnap.Channels[0]
			}
			_, _ = m.PostMessage(swarmID, memberName, defaultCh, replyText)
		}

		// Finalize turn status & check pending wakeups accumulated during turn/relay.
		m.mu.Lock()
		e = m.swarms[swarmID]
		if e == nil {
			m.mu.Unlock()
			return
		}
		mem = e.state.Members[memberName]
		isDead = mem == nil || mem.Killed || e.killing[memberName]
		shouldLoop := !isDead && e.pending[memberName] && runErr == nil
		errKind := ""
		if mem != nil && !isDead {
			mem.Activity = ""
			if !shouldLoop {
				mem.TurnStartedAt = time.Time{}
			}
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				mem.LastError = runErr.Error()
				mem.ErrorKind = classifyErrorKind(runErr.Error())
				mem.Status = StatusError
				errKind = mem.ErrorKind
			} else if shouldLoop {
				mem.LastError = ""
				mem.ErrorKind = ""
				mem.Status = StatusWorking
			} else {
				mem.LastError = ""
				mem.ErrorKind = ""
				mem.Status = StatusWaiting
			}
			mem.UpdatedAt = time.Now().UTC()
			m.persistStateLocked(e)
		}
		if !shouldLoop && e.workerDone[memberName] == doneCh {
			delete(e.workerBusy, memberName)
			delete(e.workerDone, memberName)
		}
		disableFindings = e.state.DisableFindings
		wakeCoordOnErr := !isDead && runErr != nil && !errors.Is(runErr, context.Canceled) && (!m.hasWorkingMemberLocked(e) || errKind == "auth" || errKind == "quota")
		snap := m.snapshotLocked(e, 200, 0)
		m.mu.Unlock()

		m.publish(botID, coordSess, "swarm_updated", swarmID, snap)

		if !isDead && runErr != nil && !errors.Is(runErr, context.Canceled) {
			alert := Alert{
				ID:        fmt.Sprintf("err-%s-%d", memberName, time.Now().Unix()),
				SwarmID:   swarmID,
				Kind:      errKind,
				Member:    memberName,
				Text:      fmt.Sprintf("%s (%s) failed: %s", memberName, memSnap.Driver, runErr.Error()),
				Timestamp: time.Now().UTC(),
			}
			if alert.Kind == "" {
				alert.Kind = "error"
			}
			m.publish(botID, coordSess, "swarm_alert", swarmID, alert)
			if wakeCoordOnErr && m.opts.Host != nil {
				prompt := fmt.Sprintf("<swarm_error swarm_id=%q member=%q driver=%q kind=%q>\n%s\nDo NOT retry the same driver on auth errors; switch to another working driver via swarm{action:\"model\"} and post @%s to continue.\n</swarm_error>", swarmID, memberName, memSnap.Driver, alert.Kind, runErr.Error(), memberName)
				wakeCtx := findings.WithDisableFindings(m.baseCtx, disableFindings)
				go func() {
					if err := m.opts.Host.WakeCoordinator(wakeCtx, botID, coordSess, prompt); err != nil {
						m.log.Warn("swarm: error wake coordinator failed", "swarm", swarmID, "err", err)
					}
				}()
			}
		}

		if !shouldLoop {
			return
		}
	}
}

func (m *Manager) executeCLITurn(ctx context.Context, swarmID string, mem *MemberState, forkCtx string, unread, allMsgs []BoardMessage, peers map[string]*MemberState, _ string) (string, string, error) {
	spec, ok := cliSpecs[mem.Driver]
	if !ok {
		return "", "", fmt.Errorf("unsupported CLI driver %q", mem.Driver)
	}
	var promptBuf strings.Builder
	if !mem.BriefSent || mem.ExternalSessionID == "" {
		fmt.Fprintf(&promptBuf, "<swarm_worker name=%q role=%q permission=%q work_dir=%q branch=%q>\n", mem.Name, mem.Role, mem.Permission, mem.WorkDir, mem.Branch)
		promptBuf.WriteString("You are participating in a multi-agent coding/review swarm sharing a message board.\n")
		if mem.Brief != "" {
			fmt.Fprintf(&promptBuf, "Assigned brief: %s\n", mem.Brief)
		}
		if mem.Permission == PermReadOnly || IsReadOnlyRole(mem.Role) {
			promptBuf.WriteString("You are READ-ONLY: critically review code/commits and proposals without editing files. Bounce concrete file:line defects back to @<author> across rounds; post @coordinator [verified] only once all issues are resolved.\n")
		} else {
			if mem.Branch != "" {
				promptBuf.WriteString("Commit verified changes on your isolated branch (git add && git commit) before requesting review.\n")
			}
			promptBuf.WriteString("Check the Active swarm roster below: hand off to @<reviewer> for multi-round review/fixes before reporting @coordinator [done].\n")
		}
		if m.opts.ServerURL != "" && mem.Permission != PermReadOnly {
			promptBuf.WriteString("Optionally read/post mid-turn via: deepai-deck board read --since 0 | deepai-deck board post \"@peer ...\"\n")
		}
		promptBuf.WriteString("</swarm_worker>\n\n")
		if forkCtx != "" {
			promptBuf.WriteString(forkCtx)
			promptBuf.WriteString("\n\n")
		}
	}
	promptBuf.WriteString(formatBoardSliceForPrompt(unread, allMsgs, peers, mem))
	prompt := promptBuf.String()

	_ = m.store.appendTranscript(swarmID, mem.Name, TranscriptEntry{
		Time: time.Now().UTC(), Kind: "prompt", Title: "cli inbox", Text: prompt, Driver: mem.Driver, Model: mem.Model,
	})

	var extraDirs []string
	for _, pm := range peers {
		if pm == nil || pm.Killed || pm.WorkDir == "" || pm.WorkDir == mem.WorkDir {
			continue
		}
		if !slices.Contains(extraDirs, pm.WorkDir) {
			extraDirs = append(extraDirs, pm.WorkDir)
		}
	}
	slices.Sort(extraDirs)

	req := cliExecReq{
		prompt:     prompt,
		workDir:    mem.WorkDir,
		permission: mem.Permission,
		sessionID:  mem.ExternalSessionID,
		model:      mem.Model,
		extraDirs:  extraDirs,
	}
	if !spec.supportsResume {
		req.sessionID = ""
	}
	args := spec.build(req)
	extraEnv := []string{
		"DEEPAI_SWARM_ID=" + swarmID,
		"DEEPAI_SWARM_MEMBER=" + mem.Name,
	}
	if mem.Permission != PermReadOnly {
		extraEnv = append(extraEnv, "DEEPAI_SWARM_TOKEN="+mem.MemberToken)
		if m.opts.ServerURL != "" {
			extraEnv = append(extraEnv, "DEEPAI_SWARM_URL="+m.opts.ServerURL)
		}
	}
	resolvedBin, resolvedArgs, resolvedEnv := resolveCLICommand(spec.binary, args, mem.Permission, extraEnv)
	if _, err := lookPathIn(resolvedBin, envValue(resolvedEnv, "PATH")); err != nil {
		return "", "", fmt.Errorf("CLI binary %q not found in PATH: %w", spec.binary, err)
	}

	stdout, stderr, exitCode, runErr := runCLISubprocess(ctx, resolvedBin, resolvedArgs, mem.WorkDir, resolvedEnv, func(line string) {
		if act := summarizeCLIActivity(line); act != "" {
			m.setMemberActivity(swarmID, mem.Name, act)
		}
	})
	if runErr != nil {
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		if strings.TrimSpace(stdout) != "" {
			if _, _, parseErr := spec.parse(stdout); parseErr != nil {
				if classifyErrorKind(parseErr.Error()) == "auth" {
					return "", "", fmt.Errorf("%s auth error (run `%s login` in terminal): %s", mem.Driver, spec.binary, parseErr.Error())
				}
				return "", "", fmt.Errorf("%s failed: %s", mem.Driver, parseErr.Error())
			}
		}
		msg := strings.TrimSpace(stderr)
		if msg == "" {
			msg = strings.TrimSpace(stdout)
		}
		if len(msg) > 400 {
			msg = msg[:400] + "..."
		}
		if msg != "" {
			return "", "", fmt.Errorf("%s exit %d: %w: %s", mem.Driver, exitCode, runErr, msg)
		}
		return "", "", fmt.Errorf("%s exit %d: %w", mem.Driver, exitCode, runErr)
	}
	resultText, newSID, parseErr := spec.parse(stdout)
	if parseErr != nil {
		return "", newSID, fmt.Errorf("%s output error: %w", mem.Driver, parseErr)
	}
	if newSID == "" {
		newSID = mem.ExternalSessionID
	}
	return resultText, newSID, nil
}

// SetCoordinatorState updates the coordinator member's status/activity on the
// swarm board and broadcasts swarm_updated. Never call while holding bot locks.
func (m *Manager) SetCoordinatorState(swarmID, status, activity string) {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return
	}
	mem := e.state.Members["coordinator"]
	if mem == nil || (mem.Status == status && mem.Activity == activity) {
		m.mu.Unlock()
		return
	}
	statusChanged := mem.Status != status
	actChanged := mem.Activity != activity
	now := time.Now().UTC()
	mem.Status = status
	mem.Activity = activity
	mem.UpdatedAt = now
	if status == StatusWorking {
		if mem.TurnStartedAt.IsZero() {
			mem.TurnStartedAt = now
		}
		e.coordParked = false
	} else {
		mem.TurnStartedAt = time.Time{}
	}
	if statusChanged {
		m.persistStateLocked(e)
	}
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 100, 0)
	m.mu.Unlock()
	if actChanged && strings.HasPrefix(activity, "Running ") {
		_ = m.store.appendTranscript(swarmID, "coordinator", TranscriptEntry{
			Time: now, Kind: "step", Title: "tool", Text: activity, Driver: DriverDeepAI,
		})
	}
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
}

func (m *Manager) setMemberActivity(swarmID, memberName, activity string) {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return
	}
	mem := e.state.Members[memberName]
	if mem == nil || mem.Activity == activity {
		m.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	mem.Activity = activity
	mem.UpdatedAt = now
	driver, model := mem.Driver, mem.Model
	botID, coordSess := e.state.BotID, e.state.CoordinatorSessionID
	snap := m.snapshotLocked(e, 100, 0)
	m.mu.Unlock()
	if activity != "" {
		_ = m.store.appendTranscript(swarmID, memberName, TranscriptEntry{
			Time: now, Kind: "step", Title: "activity", Text: activity, Driver: driver, Model: model,
		})
	}
	m.publish(botID, coordSess, "swarm_updated", swarmID, snap)
}

func (m *Manager) stallLoop() {
	tick := time.NewTicker(m.opts.StallInterval)
	defer tick.Stop()
	for {
		select {
		case <-m.baseCtx.Done():
			return
		case <-tick.C:
			m.checkStalls(time.Now().UTC())
		}
	}
}

func (m *Manager) checkStalls(now time.Time) {
	type nudge struct {
		swarmID         string
		botID           string
		coordSess       string
		disableFindings bool
		alert           Alert
		prompt          string
	}
	var nudges []nudge

	m.mu.Lock()
	for id, e := range m.swarms {
		if e.state.Status != SwarmActive || e.state.HeadSeq == 0 || len(e.messages) == 0 {
			continue
		}
		if coord := e.state.Members["coordinator"]; coord != nil && coord.Status == StatusWorking {
			e.idleSince = time.Time{}
			continue
		}
		if m.hasWorkingMemberLocked(e) {
			e.idleSince = time.Time{}
			stuckAfter := max(m.opts.TurnTimeout/2, time.Millisecond)
			var stuck []string
			for name, mem := range e.state.Members {
				if name != "coordinator" && !mem.Killed && !mem.TurnStartedAt.IsZero() && now.Sub(mem.TurnStartedAt) >= stuckAfter {
					stuck = append(stuck, fmt.Sprintf("%s (%s)", name, now.Sub(mem.TurnStartedAt).Truncate(time.Second)))
				}
			}
			if len(stuck) > 0 {
				slices.Sort(stuck)
				sig := fmt.Sprintf("stuck|%d|%d", e.state.HeadSeq, len(stuck))
				if e.lastStall != sig {
					e.lastStall = sig
					reason := fmt.Sprintf("worker turn(s) running unusually long: %s", strings.Join(stuck, ", "))
					nudges = append(nudges, nudge{
						swarmID:         id,
						botID:           e.state.BotID,
						coordSess:       e.state.CoordinatorSessionID,
						disableFindings: e.state.DisableFindings,
						alert: Alert{
							ID:        fmt.Sprintf("stuck-%d", e.state.HeadSeq),
							SwarmID:   id,
							Kind:      "stall",
							Text:      reason,
							Timestamp: now,
						},
						prompt: fmt.Sprintf("<swarm_monitor swarm_id=%q>[stall] %s. Call swarm(status) to inspect or kill stuck workers.</swarm_monitor>", id, reason),
					})
				}
			}
			continue
		}
		if e.idleSince.IsZero() {
			e.idleSince = now
			continue
		}
		if now.Sub(e.idleSince) < m.opts.StallThreshold {
			continue
		}
		var errs []string
		for name, mem := range e.state.Members {
			if !mem.Killed && mem.LastError != "" {
				errs = append(errs, name+":"+mem.ErrorKind)
			}
		}
		slices.Sort(errs)
		coord := e.state.Members["coordinator"]
		unreadByCoord := coord != nil && coord.LastReadSeq < e.state.HeadSeq
		lastMsg := e.messages[len(e.messages)-1]
		sig := fmt.Sprintf("%d|%s|%v", e.state.HeadSeq, strings.Join(errs, ","), unreadByCoord)
		if e.lastStall == sig {
			continue
		}
		reason := ""
		switch {
		case len(errs) > 0:
			reason = fmt.Sprintf("swarm stalled after member error(s): %s (last post #%d)", strings.Join(errs, ", "), lastMsg.Seq)
		case unreadByCoord:
			reason = fmt.Sprintf("post #%d from %s has unread updates for coordinator and all members are idle", lastMsg.Seq, lastMsg.Agent)
		case len(lastMsg.Mentions) == 0 && !lastMsg.All:
			reason = fmt.Sprintf("post #%d from %s mentioned nobody; all members are idle", lastMsg.Seq, lastMsg.Agent)
		default:
			reason = fmt.Sprintf("all members are waiting with no progress since #%d", lastMsg.Seq)
		}
		e.lastStall = sig
		nudges = append(nudges, nudge{
			swarmID:         id,
			botID:           e.state.BotID,
			coordSess:       e.state.CoordinatorSessionID,
			disableFindings: e.state.DisableFindings,
			alert: Alert{
				ID:        fmt.Sprintf("stall-%d", lastMsg.Seq),
				SwarmID:   id,
				Kind:      "stall",
				Text:      reason,
				Timestamp: now,
			},
			prompt: fmt.Sprintf("<swarm_monitor swarm_id=%q>[stall] %s. Call read_board / swarm(status) to inspect, dispatch next discussion/fix round, or merge branches and call swarm{action:\"finish\"}.</swarm_monitor>", id, reason),
		})
	}
	m.mu.Unlock()

	for _, n := range nudges {
		m.publish(n.botID, n.coordSess, "swarm_alert", n.swarmID, n.alert)
		if m.opts.Host != nil {
			go func(n nudge) {
				wakeCtx := findings.WithDisableFindings(m.baseCtx, n.disableFindings)
				if err := m.opts.Host.WakeCoordinator(wakeCtx, n.botID, n.coordSess, n.prompt); err != nil {
					m.log.Warn("swarm: stall wake failed", "swarm", n.swarmID, "err", err)
				}
			}(n)
		}
	}
}

// ValidateMemberToken checks X-Swarm-Member-Token and returns the authenticated member name.
func (m *Manager) ValidateMemberToken(swarmID, token string) (string, bool) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return "", false
	}
	for name, mem := range e.state.Members {
		if !mem.Killed && !e.killing[name] && mem.MemberToken != "" && subtle.ConstantTimeCompare([]byte(mem.MemberToken), []byte(token)) == 1 {
			return name, true
		}
	}
	return "", false
}

// ListSwarms returns summaries of all known swarms, optionally filtered.
func (m *Manager) ListSwarms(sessionID, workDir string) []SwarmSummary {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SwarmSummary, 0, len(m.swarms))
	for _, e := range m.swarms {
		if sessionID != "" && e.state.CoordinatorSessionID != sessionID {
			continue
		}
		if workDir != "" && e.state.WorkDir != workDir {
			continue
		}
		var working, waiting, errCount, killed int
		for name, mem := range e.state.Members {
			if name == "coordinator" {
				continue
			}
			switch {
			case mem.Killed:
				killed++
			case mem.Status == StatusWorking:
				working++
			case mem.Status == StatusError:
				errCount++
			default:
				waiting++
			}
		}
		out = append(out, SwarmSummary{
			ID:                   e.state.ID,
			Title:                e.state.Title,
			CoordinatorSessionID: e.state.CoordinatorSessionID,
			BotID:                e.state.BotID,
			WorkDir:              e.state.WorkDir,
			Status:               e.state.Status,
			HeadSeq:              e.state.HeadSeq,
			Working:              working,
			Waiting:              waiting,
			Errors:               errCount,
			Killed:               killed,
			TotalMembers:         len(e.state.Members),
			CreatedAt:            e.state.CreatedAt,
			UpdatedAt:            e.state.UpdatedAt,
		})
	}
	slices.SortFunc(out, func(a, b SwarmSummary) int {
		return b.UpdatedAt.Compare(a.UpdatedAt)
	})
	return out
}

// SwarmBotID returns the owning bot ID for swarmID without building a full snapshot.
func (m *Manager) SwarmBotID(swarmID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return "", ErrSwarmNotFound
	}
	return e.state.BotID, nil
}

// GetSnapshot returns the full SwarmSnapshot for API/Web rendering.
func (m *Manager) GetSnapshot(swarmID string, tail, before int) (*SwarmSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.swarms[swarmID]
	if e == nil {
		return nil, ErrSwarmNotFound
	}
	return m.snapshotLocked(e, tail, before), nil
}

func (m *Manager) snapshotLocked(e *swarmEntry, tail, before int) *SwarmSnapshot {
	if tail <= 0 {
		tail = 200
	}
	msgs := e.messages
	offset := 0
	if before > 0 && before < len(msgs) {
		msgs = msgs[:before]
	}
	if len(msgs) > tail {
		offset = len(msgs) - tail
		msgs = msgs[offset:]
	}
	msgsCopy := slices.Clone(msgs)

	members := make([]MemberView, 0, len(e.state.Members))
	var alerts []Alert
	for _, mem := range e.state.Members {
		members = append(members, mem.PublicCopy(e.state.HeadSeq))
		if !mem.Killed && mem.LastError != "" {
			kind := mem.ErrorKind
			if kind == "" {
				kind = "error"
			}
			alerts = append(alerts, Alert{
				ID:        "err-" + mem.Name,
				SwarmID:   e.state.ID,
				Kind:      kind,
				Member:    mem.Name,
				Text:      fmt.Sprintf("%s (%s): %s", mem.Name, mem.Driver, mem.LastError),
				Timestamp: mem.UpdatedAt,
			})
		}
	}
	slices.SortFunc(members, func(a, b MemberView) int {
		if a.Name == "coordinator" {
			return -1
		}
		if b.Name == "coordinator" {
			return 1
		}
		order := func(s string) int {
			switch s {
			case StatusWorking:
				return 0
			case StatusError:
				return 1
			case StatusWaiting, StatusStopped:
				return 2
			default:
				return 3
			}
		}
		if oa, ob := order(a.Status), order(b.Status); oa != ob {
			return oa - ob
		}
		return strings.Compare(a.Name, b.Name)
	})
	var planCopy *Plan
	if e.plan != nil {
		cp := *e.plan
		planCopy = &cp
	}
	chCopy := map[string]*ChannelInfo{}
	for k, v := range e.state.Channels {
		cp := *v
		chCopy[k] = &cp
	}
	var cfgCopy *SwarmConfig
	if e.state.Config != nil {
		cp := *e.state.Config
		cfgCopy = &cp
	}
	return &SwarmSnapshot{
		ID:                   e.state.ID,
		Title:                e.state.Title,
		CoordinatorSessionID: e.state.CoordinatorSessionID,
		BotID:                e.state.BotID,
		WorkDir:              e.state.WorkDir,
		Status:               e.state.Status,
		HeadSeq:              e.state.HeadSeq,
		DisableFindings:      e.state.DisableFindings,
		Config:               cfgCopy,
		Plan:                 planCopy,
		Channels:             chCopy,
		Members:              members,
		Messages:             msgsCopy,
		MessagesOffset:       offset,
		Edges:                computeEdges(e.messages, e.state.Members),
		Alerts:               alerts,
		CreatedAt:            e.state.CreatedAt,
		UpdatedAt:            e.state.UpdatedAt,
	}
}

// GetMemberDiff inspects git diff for a member's isolated worktree.
func (m *Manager) GetMemberDiff(ctx context.Context, swarmID, memberName string) (DiffReport, error) {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return DiffReport{}, ErrSwarmNotFound
	}
	mem := e.state.Members[memberName]
	if mem == nil {
		m.mu.Unlock()
		return DiffReport{}, ErrMemberNotFound
	}
	cp := *mem
	m.mu.Unlock()
	return InspectDiff(ctx, &cp, 64*1024)
}

// GetMemberTranscript returns the persisted log entries for a member from swarms.db.
func (m *Manager) GetMemberTranscript(swarmID, memberName string, limit int) ([]TranscriptEntry, error) {
	m.mu.Lock()
	e := m.swarms[swarmID]
	if e == nil {
		m.mu.Unlock()
		return nil, ErrSwarmNotFound
	}
	if e.state.Members[memberName] == nil {
		m.mu.Unlock()
		return nil, ErrMemberNotFound
	}
	m.mu.Unlock()
	return m.store.readTranscript(swarmID, memberName, limit)
}

func (m *Manager) statusTableLocked(e *swarmEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Swarm %s (%s) — head #%d\n", e.state.ID, e.state.Title, e.state.HeadSeq)
	names := slices.Sorted(maps.Keys(e.state.Members))
	for _, name := range names {
		mem := e.state.Members[name]
		if mem.Killed {
			continue
		}
		extra := ""
		if mem.Branch != "" {
			extra = " branch=" + mem.Branch
		}
		if mem.Brief != "" {
			extra += " brief=" + fmt.Sprintf("%q", shortOneLine(mem.Brief, 72))
		}
		if mem.LastError != "" {
			extra += " err=" + mem.LastError
		}
		fmt.Fprintf(&b, "- %s [%s/%s %s] state=%s read=#%d posts=%d%s\n",
			mem.Name, mem.Role, mem.Driver, mem.Permission, mem.Status, mem.LastReadSeq, mem.Posts, extra)
	}
	return b.String()
}

func workerSystemPrompt(m MemberState) string {
	if IsReadOnlyRole(m.Role) || m.Permission == PermReadOnly {
		return fmt.Sprintf("You are swarm member %q (role=%s, permission=%s) in a multi-agent team collaborating via a shared message board. Inspect code/commits and peer arguments rigorously, cite earlier posts by #seq, bounce concrete issues directly back to @<author> across rounds, and endorse @coordinator [verified] only when verified clean.", m.Name, m.Role, m.Permission)
	}
	return fmt.Sprintf("You are swarm member %q (role=%s, permission=%s) in a multi-agent team collaborating via a shared message board. Stay within your brief, commit verified changes on your isolated branch when applicable, cite earlier posts by #seq, iterate directly with @<reviewer> / @<peer> on the roster until feedback converges, and report @coordinator [done] once verified.", m.Name, m.Role, m.Permission)
}
