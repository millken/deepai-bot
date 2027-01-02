package findings

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/millken/deepai/pkg/config"
)

const (
	eventQueueCap    = 256
	observerQueueCap = 64
)

var (
	urlCredRE       = regexp.MustCompile(`(://)[^/\s:@]+:[^/\s@]+@`)
	sealedRE        = regexp.MustCompile(`enc:v1:[A-Za-z0-9+/=._:-]+`)
	bearerRE        = regexp.MustCompile(`(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]+`)
	skKeyRE         = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{6,}`)
	ghTokenRE       = regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9_]{6,}`)
	kvSecretRE      = regexp.MustCompile(`(?i)(\b(?:token|api[_-]?key|secret|password|passwd|pwd)\s*[=:]\s*)("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\S+)`)
	redactedRE      = regexp.MustCompile(`\[REDACTED:[A-Z0-9_]+\]`)
	redactedExactRE = regexp.MustCompile(`^\[REDACTED:[A-Z0-9_]+\]$`)
)

// Config configures a findings Service.
type Config struct {
	DBPath          string
	AppHome         string
	FindingsModel   string
	SwarmBoardsDir  string
	Loader          SessionMessageLoader
	Secrets         SecretEnumerator
	Models          ModelResolver
	SkillValidator  SkillValidator
	SwarmLauncher   SwarmLauncher
	TriageAnalyzer  TriageAnalyzer
	Metrics         MetricsRecorder
	Logger          *slog.Logger
	DisableObserver bool
}

// Service manages background findings ingestion, observation, storage, and actions.
type Service struct {
	cfg    Config
	store  *Store
	logger *slog.Logger

	eventCh    chan EventRef
	observerCh chan observeJob
	limiter    *rateLimiter

	lifeMu       sync.RWMutex
	started      bool
	closed       bool
	cancelWorker context.CancelFunc
	wg           sync.WaitGroup
}

// NewService opens findings.db and validates static configuration.
func NewService(cfg Config) (*Service, error) {
	if model := strings.TrimSpace(cfg.FindingsModel); model != "" {
		if cfg.Models == nil || !cfg.Models.HasModel(model) {
			return nil, fmt.Errorf("%w: findings_model %q is not registered", ErrInvalidInput, model)
		}
		cfg.FindingsModel = model
	}
	if cfg.AppHome == "" {
		if h := config.Home(); h != "" {
			cfg.AppHome = filepath.Join(h, "deck")
		}
	}
	if cfg.SwarmBoardsDir == "" && cfg.AppHome != "" {
		cfg.SwarmBoardsDir = filepath.Join(cfg.AppHome, "swarms")
	}
	st, err := OpenStore(cfg.DBPath, cfg.AppHome)
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		cfg:        cfg,
		store:      st,
		logger:     logger,
		eventCh:    make(chan EventRef, eventQueueCap),
		observerCh: make(chan observeJob, observerQueueCap),
		limiter:    newRateLimiter(observerRatePerMin, time.Minute),
	}, nil
}

// Store exposes the underlying findings Store.
func (s *Service) Store() *Store {
	if s == nil {
		return nil
	}
	return s.store
}

// Start launches the background ingest worker (and observer worker when enabled).
func (s *Service) Start() error {
	if s == nil {
		return nil
	}
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: service already closed", ErrConflict)
	}
	if s.started {
		return nil
	}
	if s.cfg.FindingsModel != "" {
		if s.cfg.Models == nil || !s.cfg.Models.HasModel(s.cfg.FindingsModel) {
			return fmt.Errorf("%w: findings_model %q is not registered", ErrInvalidInput, s.cfg.FindingsModel)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancelWorker = cancel
	s.started = true
	s.wg.Go(func() { s.runIngestWorker(ctx) })
	if !s.cfg.DisableObserver {
		s.wg.Go(func() { s.runObserverWorker(ctx) })
	}
	return nil
}

// Close stops accepting events and waits for background workers up to ctx's deadline.
func (s *Service) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.lifeMu.Lock()
	if s.closed {
		s.lifeMu.Unlock()
		return nil
	}
	s.closed = true
	started := s.started
	cancel := s.cancelWorker
	close(s.eventCh)
	s.lifeMu.Unlock()

	if !started {
		return s.store.Close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	var drainErr error
	if dl, ok := ctx.Deadline(); ok {
		grace := max(time.Until(dl)/2, 0)
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			if cancel != nil {
				cancel()
			}
			select {
			case <-done:
				drainErr = context.DeadlineExceeded
			case <-ctx.Done():
				drainErr = ctx.Err()
			}
		case <-ctx.Done():
			if cancel != nil {
				cancel()
			}
			drainErr = ctx.Err()
		}
	} else {
		select {
		case <-done:
		case <-ctx.Done():
			if cancel != nil {
				cancel()
			}
			drainErr = ctx.Err()
		}
	}
	if cancel != nil {
		cancel()
	}
	return errors.Join(drainErr, s.store.Close())
}

// OnTurnSettled enqueues a chat turn settlement envelope without blocking.
func (s *Service) OnTurnSettled(ev EventRef) {
	ev.Plane = cmp.Or(ev.Plane, PlaneChat)
	s.enqueue(ev)
}

// OnSwarmEvent enqueues a swarm event envelope without blocking.
func (s *Service) OnSwarmEvent(ev EventRef) {
	ev.Plane = cmp.Or(ev.Plane, PlaneSwarm)
	s.enqueue(ev)
}

// OnWorkflowFinished enqueues a workflow completion envelope without blocking.
func (s *Service) OnWorkflowFinished(ev EventRef) {
	ev.Plane = cmp.Or(ev.Plane, PlaneWorkflow)
	s.enqueue(ev)
}

// OnScheduleFinished enqueues a schedule run completion envelope without blocking.
func (s *Service) OnScheduleFinished(ev EventRef) {
	ev.Plane = cmp.Or(ev.Plane, PlaneSchedule)
	s.enqueue(ev)
}

func (s *Service) enqueue(ev EventRef) {
	if s == nil || ev.DisableFindings {
		return
	}
	if len(ev.Metrics) > MaxEventMetrics {
		ev.Metrics = slices.Clone(ev.Metrics[:MaxEventMetrics])
	} else if len(ev.Metrics) > 0 {
		ev.Metrics = slices.Clone(ev.Metrics)
	}
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	s.lifeMu.RLock()
	if !s.started || s.closed {
		s.lifeMu.RUnlock()
		return
	}
	select {
	case s.eventCh <- ev:
	default:
		s.recordDropped("event_queue_full")
	}
	s.lifeMu.RUnlock()
}

// AddManualNote validates, scrubs, and persists an explicit user finding note (<= 8 KiB).
func (s *Service) AddManualNote(ctx context.Context, req ManualNoteRequest) (Finding, error) {
	if s == nil || s.store == nil {
		return Finding{}, fmt.Errorf("%w: findings service unavailable", ErrInvalidInput)
	}
	totalBytes := len(req.Title) + len(req.Note) + len(req.Evidence)
	for _, f := range req.Files {
		totalBytes += len(f)
	}
	if totalBytes > MaxManualNoteBytes {
		return Finding{}, fmt.Errorf("%w: manual note exceeds %d bytes", ErrInvalidInput, MaxManualNoteBytes)
	}
	rawNote := strings.TrimSpace(req.Note)
	rawTitle := strings.TrimSpace(req.Title)
	if rawNote == "" && rawTitle == "" {
		return Finding{}, fmt.Errorf("%w: note or title is required", ErrInvalidInput)
	}
	canonDir := s.store.ResolveProjectDir(req.WorkDir)
	if canonDir == "" {
		return Finding{}, fmt.Errorf("%w: work_dir is required", ErrInvalidInput)
	}
	axis := cmp.Or(strings.TrimSpace(req.Axis), AxisProjectDomain)
	if axis != AxisProjectDomain && axis != AxisAgentInvariant {
		return Finding{}, fmt.Errorf("%w: invalid axis %q", ErrInvalidInput, axis)
	}
	targetHint := cmp.Or(strings.TrimSpace(req.TargetHint), TargetCodeOrIssue)
	switch targetHint {
	case TargetCodeOrIssue, TargetProjectSkill, TargetWorkflowGuard, TargetGlobalHarness:
	default:
		return Finding{}, fmt.Errorf("%w: invalid target_hint %q", ErrInvalidInput, targetHint)
	}
	severity := cmp.Or(strings.TrimSpace(req.Severity), SeverityMedium)
	switch severity {
	case SeverityLow, SeverityMedium, SeverityHigh:
	default:
		return Finding{}, fmt.Errorf("%w: invalid severity %q", ErrInvalidInput, severity)
	}

	var secrets []string
	if s.cfg.Secrets != nil {
		var err error
		secrets, err = s.cfg.Secrets.ListSecretValues(ctx, req.BotID)
		if err != nil {
			s.recordDropped("secret_store_err")
			return Finding{}, fmt.Errorf("list bot secrets: %w", err)
		}
	}

	note := strings.TrimSpace(ScrubFullText(rawNote, secrets))
	title := strings.TrimSpace(ScrubFullText(rawTitle, secrets))
	if title == "" {
		firstLine, _, _ := strings.Cut(note, "\n")
		title = strings.TrimSpace(CropSanitizedText(firstLine, MaxTitleBytes))
	} else {
		title = CropSanitizedText(title, MaxTitleBytes)
	}
	if note == "" {
		note = title
	}
	evidence := CropSanitizedText(strings.TrimSpace(ScrubFullText(req.Evidence, secrets)), MaxEvidenceBytes)

	var files []string
	for _, fp := range req.Files {
		fp = strings.TrimSpace(ScrubFullText(fp, secrets))
		if fp != "" {
			files = append(files, fp)
		}
	}

	prov := map[string]string{}
	if req.BotID != "" {
		prov["bot_id"] = req.BotID
	}
	if req.SessionID != "" {
		prov["session_id"] = req.SessionID
	}
	if req.TurnID != "" {
		prov["turn_id"] = req.TurnID
	}

	head, dirty := s.store.GitSnapshot(ctx, canonDir)
	now := time.Now().UTC()
	f := Finding{
		ProjectDir: canonDir,
		Source:     SourceManual,
		Plane:      PlaneManual,
		SignalKind: SignalManualNote,
		Axis:       axis,
		TargetHint: targetHint,
		Severity:   severity,
		Status:     StatusOpen,
		Title:      title,
		Detail:     note,
		Files:      files,
		Evidence:   evidence,
		Provenance: prov,
		GitHead:    head,
		GitDirty:   dirty,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := s.store.InsertFinding(ctx, &f); err != nil {
		s.recordDropped("write_error")
		return Finding{}, err
	}
	s.recordFinding(SourceManual, axis)
	return f, nil
}

// RecordWorkflowFinding validates, scrubs, deduplicates, and persists a finding emitted by findings.report(...) in a workflow run.
func (s *Service) RecordWorkflowFinding(ctx context.Context, req WorkflowFindingRequest) (string, error) {
	if req.DisableFindings || DisableFindingsFromContext(ctx) {
		return "", nil
	}
	if s == nil || s.store == nil {
		return "", fmt.Errorf("%w: findings service unavailable", ErrInvalidInput)
	}
	canonDir := s.store.ResolveProjectDir(req.WorkDir)
	if canonDir == "" {
		return "", fmt.Errorf("%w: work_dir is required", ErrInvalidInput)
	}
	rawTitle := strings.TrimSpace(req.Title)
	rawDetail := strings.TrimSpace(req.Detail)
	if rawTitle == "" || rawDetail == "" {
		return "", fmt.Errorf("%w: title and detail are required", ErrInvalidInput)
	}

	axis := strings.ToLower(strings.TrimSpace(req.Axis))
	if axis != AxisProjectDomain && axis != AxisAgentInvariant {
		axis = AxisProjectDomain
	}
	targetHint := strings.ToLower(strings.TrimSpace(req.TargetHint))
	switch targetHint {
	case TargetCodeOrIssue, TargetProjectSkill, TargetWorkflowGuard, TargetGlobalHarness:
	default:
		targetHint = TargetCodeOrIssue
	}
	var severity string
	switch strings.ToLower(strings.TrimSpace(req.Severity)) {
	case "critical", "p0", "p1", SeverityHigh:
		severity = SeverityHigh
	case "p3", "info", SeverityLow:
		severity = SeverityLow
	default:
		severity = SeverityMedium
	}

	var secrets []string
	if s.cfg.Secrets != nil {
		var err error
		secrets, err = s.cfg.Secrets.ListSecretValues(ctx, "")
		if err != nil {
			s.recordDropped("secret_store_err")
			return "", fmt.Errorf("list bot secrets: %w", err)
		}
	}

	title := CropSanitizedText(strings.TrimSpace(ScrubFullText(rawTitle, secrets)), MaxTitleBytes)
	detail := CropSanitizedText(strings.TrimSpace(ScrubFullText(rawDetail, secrets)), MaxManualNoteBytes)
	if title == "" || detail == "" {
		return "", fmt.Errorf("%w: title and detail became empty after sanitization", ErrInvalidInput)
	}
	evidence := CropSanitizedText(strings.TrimSpace(ScrubFullText(req.Evidence, secrets)), MaxEvidenceBytes)

	var files []string
	for _, fp := range req.Files {
		fp = strings.TrimSpace(ScrubFullText(fp, secrets))
		if fp == "" {
			continue
		}
		if filepath.IsAbs(fp) {
			if rel, rerr := filepath.Rel(canonDir, filepath.Clean(fp)); rerr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				fp = filepath.ToSlash(rel)
			}
		}
		if !slices.Contains(files, fp) {
			files = append(files, fp)
		}
	}

	prov := map[string]string{"plane": PlaneWorkflow}
	if runID := strings.TrimSpace(req.RunID); runID != "" {
		prov["run_id"] = runID
	}
	if wfName := strings.TrimSpace(req.WorkflowName); wfName != "" {
		prov["workflow"] = wfName
	}
	if cat := strings.TrimSpace(ScrubFullText(req.Category, secrets)); cat != "" {
		prov["category"] = CropSanitizedText(cat, 64)
	}
	if req.Confidence > 0 {
		prov["confidence"] = strconv.Itoa(min(req.Confidence, 100))
	}

	head, dirty := s.store.GitSnapshot(ctx, canonDir)
	now := time.Now().UTC()
	f := Finding{
		ProjectDir: canonDir,
		Source:     SourceWorkflow,
		Plane:      PlaneWorkflow,
		SignalKind: SignalWorkflowReport,
		Axis:       axis,
		TargetHint: targetHint,
		Severity:   severity,
		Status:     StatusOpen,
		Title:      title,
		Detail:     detail,
		Files:      files,
		Evidence:   evidence,
		Provenance: prov,
		GitHead:    head,
		GitDirty:   dirty,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	targetKey := strings.TrimSpace(ScrubFullText(req.DedupKey, secrets))
	if targetKey == "" {
		sortedFiles := slices.Clone(files)
		slices.Sort(sortedFiles)
		targetKey = strings.ToLower(title) + "|" + strings.Join(sortedFiles, ",")
	}
	id, suppressed, err := s.store.UpsertHardSignal(ctx, &f, targetKey, now)
	if err != nil {
		s.recordDropped("write_error")
		return "", err
	}
	if !suppressed {
		s.recordFinding(SourceWorkflow, axis)
	}
	return id, nil
}

func (s *Service) runIngestWorker(ctx context.Context) {
	defer close(s.observerCh)
	for ev := range s.eventCh {
		if ev.DisableFindings {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		s.processEvent(ctx, ev)
	}
}

func (s *Service) processEvent(ctx context.Context, ev EventRef) {
	canonDir := s.store.ResolveProjectDir(ev.WorkDir)
	if canonDir == "" {
		return
	}
	head, dirty := s.store.GitSnapshot(ctx, canonDir)
	projectID := ProjectID(canonDir)

	candidates := evaluateHardSignals(ev, canonDir, projectID, head, dirty)
	for i := range candidates {
		c := candidates[i]
		_, suppressed, err := s.store.UpsertHardSignal(ctx, &c.finding, c.targetKey, ev.OccurredAt)
		if err != nil {
			s.logger.Warn("findings hard signal write failed", "signal_kind", c.finding.SignalKind, "error", err)
			s.recordDropped("write_error")
			continue
		}
		if !suppressed {
			s.recordFinding(SourceHardSignal, c.finding.Axis)
		}
	}

	if !s.cfg.DisableObserver {
		s.maybeEnqueueObserver(ctx, ev, canonDir, head, dirty)
	}
}

type hardSignalCandidate struct {
	finding   Finding
	targetKey string
}

func evaluateHardSignals(ev EventRef, canonDir, projectID, gitHead string, gitDirty *bool) []hardSignalCandidate {
	prov := eventProvenance(ev)
	var out []hardSignalCandidate
	add := func(signalKind, axis, targetHint, severity, targetKey, title, detail, evidence string) {
		out = append(out, hardSignalCandidate{
			targetKey: targetKey,
			finding: Finding{
				ProjectID:  projectID,
				ProjectDir: canonDir,
				Source:     SourceHardSignal,
				Plane:      ev.Plane,
				SignalKind: signalKind,
				Axis:       axis,
				TargetHint: targetHint,
				Severity:   severity,
				Title:      CropSanitizedText(title, MaxTitleBytes),
				Detail:     CropSanitizedText(detail, MaxDetailBytes),
				Evidence:   CropSanitizedText(evidence, MaxEvidenceBytes),
				Provenance: prov,
				GitHead:    gitHead,
				GitDirty:   gitDirty,
			},
		})
	}

	// 1. repeated_tool_failure: >=3 consecutive failures of same tool OR >=2 unrecovered failures of same (tool, target_key).
	emittedToolKeys := make(map[string]struct{})
	var streakTool string
	var streakTarget string
	var streakCount int
	streakEmitted := false
	flushStreak := func() {
		if streakCount >= 3 && !streakEmitted {
			axis, hint := toolFailureAxis(streakTool)
			tk := streakTool
			if streakTarget != "" {
				tk = streakTool + ":" + streakTarget
			}
			emittedToolKeys[tk] = struct{}{}
			add(
				SignalRepeatedToolFailure, axis, hint, SeverityHigh, tk,
				fmt.Sprintf("Repeated %s failure (%d consecutive)", streakTool, streakCount),
				fmt.Sprintf("Tool %q failed %d consecutive times in a single turn.", streakTool, streakCount),
				fmt.Sprintf("tool=%s target=%s consecutive_failures=%d", streakTool, streakTarget, streakCount),
			)
		}
	}
	type pairStat struct {
		fails      int
		lastStatus string
	}
	pairStats := make(map[[2]string]*pairStat)
	for _, m := range ev.Metrics {
		if m.ToolName == "" {
			continue
		}
		if m.Status == "failed" {
			if m.ToolName == streakTool {
				streakCount++
				if streakTarget == "" {
					streakTarget = m.TargetKey
				}
			} else {
				flushStreak()
				streakTool = m.ToolName
				streakTarget = m.TargetKey
				streakCount = 1
				streakEmitted = false
			}
			if streakCount >= 3 && !streakEmitted {
				flushStreak()
				streakEmitted = true
			}
		} else {
			flushStreak()
			streakTool = ""
			streakTarget = ""
			streakCount = 0
			streakEmitted = false
		}
		if m.TargetKey != "" {
			key := [2]string{m.ToolName, m.TargetKey}
			st := pairStats[key]
			if st == nil {
				st = &pairStat{}
				pairStats[key] = st
			}
			if m.Status == "failed" {
				st.fails++
			}
			st.lastStatus = m.Status
		}
	}
	flushStreak()

	pairKeys := make([][2]string, 0, len(pairStats))
	for k := range pairStats {
		pairKeys = append(pairKeys, k)
	}
	sort.Slice(pairKeys, func(i, j int) bool {
		if pairKeys[i][0] != pairKeys[j][0] {
			return pairKeys[i][0] < pairKeys[j][0]
		}
		return pairKeys[i][1] < pairKeys[j][1]
	})
	for _, k := range pairKeys {
		st := pairStats[k]
		if st.fails < 2 || st.lastStatus != "failed" {
			continue
		}
		tk := k[0] + ":" + k[1]
		if _, dup := emittedToolKeys[tk]; dup {
			continue
		}
		axis, hint := toolFailureAxis(k[0])
		add(
			SignalRepeatedToolFailure, axis, hint, SeverityMedium, tk,
			fmt.Sprintf("Unrecovered %s failures (%d attempts)", k[0], st.fails),
			fmt.Sprintf("Tool %q failed %d times on target %q and remained failed at turn end.", k[0], st.fails, k[1]),
			fmt.Sprintf("tool=%s target=%s failures=%d final_status=%s", k[0], k[1], st.fails, st.lastStatus),
		)
	}

	// 2. runcode_degradation: run_code abnormal outcome followed by >=3 serial bash/read_file calls.
	for i, m := range ev.Metrics {
		if m.ToolName != "run_code" {
			continue
		}
		switch m.Outcome {
		case "call_limit", "timeout", "memory", "error":
		default:
			continue
		}
		serialFallback := 0
		for _, later := range ev.Metrics[i+1:] {
			if later.ToolName == "bash" || later.ToolName == "read_file" {
				serialFallback++
			}
		}
		if serialFallback >= 3 {
			tk := cmp.Or(m.TargetKey, "run_code:"+m.Outcome)
			add(
				SignalRunCodeDegradation, AxisAgentInvariant, TargetGlobalHarness, SeverityMedium, tk,
				fmt.Sprintf("run_code degradation (%s -> %d serial calls)", m.Outcome, serialFallback),
				fmt.Sprintf("run_code exited with outcome %q and was followed by %d serial bash/read_file calls in the same turn.", m.Outcome, serialFallback),
				fmt.Sprintf("outcome=%s serial_calls=%d target=%s", m.Outcome, serialFallback, m.TargetKey),
			)
			break
		}
	}

	// 3. turn_abnormal_end: failed/timed_out excluding client/shutdown cancel.
	if (ev.TurnStatus == "failed" || ev.TurnStatus == "timed_out") &&
		ev.CancelSource != "client" && ev.CancelSource != "shutdown" {
		add(
			SignalTurnAbnormalEnd, AxisAgentInvariant, TargetGlobalHarness, SeverityHigh, ev.TurnStatus,
			fmt.Sprintf("Turn ended abnormally (%s)", ev.TurnStatus),
			fmt.Sprintf("Plane %q turn ended with status %q (cancel_source=%q).", ev.Plane, ev.TurnStatus, ev.CancelSource),
			fmt.Sprintf("plane=%s turn_status=%s cancel_source=%s", ev.Plane, ev.TurnStatus, ev.CancelSource),
		)
	}

	// 4. swarm_member_alert: error/stall/worktree excluding quota.
	switch ev.ErrorKind {
	case "error", "stall", "worktree":
		axis := AxisAgentInvariant
		hint := TargetGlobalHarness
		if ev.ErrorKind == "worktree" {
			axis = AxisProjectDomain
			hint = TargetCodeOrIssue
		}
		add(
			SignalSwarmMemberAlert, axis, hint, SeverityHigh, ev.ErrorKind,
			fmt.Sprintf("Swarm member alert (%s)", ev.ErrorKind),
			fmt.Sprintf("Swarm %q emitted member alert of kind %q.", ev.SwarmID, ev.ErrorKind),
			fmt.Sprintf("swarm_id=%s error_kind=%s", ev.SwarmID, ev.ErrorKind),
		)
	}

	// 5. workflow_run_failed (Phase 2).
	switch ev.WorkflowOutcome {
	case "error", "stalled", "timeout", "memory":
		add(
			SignalWorkflowRunFailed, AxisProjectDomain, TargetWorkflowGuard, SeverityHigh, ev.WorkflowOutcome,
			fmt.Sprintf("Workflow run failed (%s)", ev.WorkflowOutcome),
			fmt.Sprintf("Workflow run %q finished with outcome %q.", ev.RunID, ev.WorkflowOutcome),
			fmt.Sprintf("run_id=%s outcome=%s", ev.RunID, ev.WorkflowOutcome),
		)
	}

	// 6. schedule_run_degraded (Phase 2).
	if ev.ScheduleStatus == "failed" || ev.ScheduleStatus == "timed_out" || ev.AutoAnswers > 0 {
		tk := ev.ScheduleStatus
		if tk != "failed" && tk != "timed_out" {
			tk = "auto_answers"
		}
		add(
			SignalScheduleRunDegraded, AxisProjectDomain, TargetWorkflowGuard, SeverityMedium, tk,
			fmt.Sprintf("Schedule run degraded (%s)", tk),
			fmt.Sprintf("Schedule run %q finished with status %q and auto_answers=%d.", ev.RunID, ev.ScheduleStatus, ev.AutoAnswers),
			fmt.Sprintf("run_id=%s status=%s auto_answers=%d", ev.RunID, ev.ScheduleStatus, ev.AutoAnswers),
		)
	}

	return out
}

func toolFailureAxis(toolName string) (axis, targetHint string) {
	if toolName == "bash" {
		return AxisProjectDomain, TargetCodeOrIssue
	}
	return AxisAgentInvariant, TargetGlobalHarness
}

func eventProvenance(ev EventRef) map[string]string {
	prov := map[string]string{}
	if ev.BotID != "" {
		prov["bot_id"] = ev.BotID
	}
	if ev.SessionID != "" {
		prov["session_id"] = ev.SessionID
	}
	if ev.TurnID != "" {
		prov["turn_id"] = ev.TurnID
	}
	if ev.SwarmID != "" {
		prov["swarm_id"] = ev.SwarmID
	}
	if ev.RunID != "" {
		prov["run_id"] = ev.RunID
	}
	if ev.Model != "" {
		prov["model"] = ev.Model
	}
	return prov
}

func (s *Service) recordFinding(source, axis string) {
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.RecordFinding(source, axis)
	}
}

func (s *Service) recordDropped(reason string) {
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.RecordDropped(reason)
	}
}

func (s *Service) recordObserverRun(status string) {
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.RecordObserverRun(status)
	}
}

func (s *Service) recordAction(action string) {
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.RecordAction(action)
	}
}

// ScrubFullText strips hidden/control Unicode characters, masks known bot secrets
// (longest first), and regex-masks common credential formats.
func ScrubFullText(raw string, secrets []string) string {
	out := stripHiddenUnicode(raw)
	if len(secrets) > 0 {
		sorted := make([]string, 0, len(secrets))
		for _, sec := range secrets {
			if sec == "" {
				continue
			}
			sorted = append(sorted, sec)
			if cleaned := stripHiddenUnicode(sec); cleaned != "" && cleaned != sec {
				sorted = append(sorted, cleaned)
			}
		}
		sort.Slice(sorted, func(i, j int) bool {
			return len(sorted[i]) > len(sorted[j])
		})
		for _, sec := range sorted {
			out = strings.ReplaceAll(out, sec, "[REDACTED:BOT_SECRET]")
		}
	}
	out = urlCredRE.ReplaceAllString(out, "${1}[REDACTED:URL_CRED]@")
	out = sealedRE.ReplaceAllString(out, "[REDACTED:SEALED]")
	out = bearerRE.ReplaceAllStringFunc(out, func(match string) string {
		parts := bearerRE.FindStringSubmatchIndex(match)
		if len(parts) < 4 {
			return match
		}
		prefix := match[parts[2]:parts[3]]
		val := strings.TrimSpace(match[parts[3]:])
		if redactedExactRE.MatchString(val) {
			return match
		}
		return prefix + "[REDACTED:TOKEN]"
	})
	out = skKeyRE.ReplaceAllString(out, "[REDACTED:API_KEY]")
	out = ghTokenRE.ReplaceAllString(out, "[REDACTED:GH_TOKEN]")
	out = kvSecretRE.ReplaceAllStringFunc(out, func(match string) string {
		parts := kvSecretRE.FindStringSubmatchIndex(match)
		if len(parts) < 6 {
			return match
		}
		val := match[parts[4]:parts[5]]
		checkVal := val
		if len(checkVal) >= 2 && ((checkVal[0] == '"' && checkVal[len(checkVal)-1] == '"') || (checkVal[0] == '\'' && checkVal[len(checkVal)-1] == '\'')) {
			checkVal = checkVal[1 : len(checkVal)-1]
		}
		if redactedExactRE.MatchString(checkVal) {
			return match
		}
		return match[parts[2]:parts[3]] + "[REDACTED:SECRET]"
	})
	return out
}

func stripHiddenUnicode(s string) string {
	var b strings.Builder
	dirty := false
	for i, r := range s {
		if isHiddenOrControlUnicode(r) {
			if !dirty {
				b.Grow(len(s))
				b.WriteString(s[:i])
				dirty = true
			}
			continue
		}
		if dirty {
			b.WriteRune(r)
		}
	}
	if !dirty {
		return s
	}
	return b.String()
}

func isHiddenOrControlUnicode(r rune) bool {
	switch {
	case r < 0x20 && r != '\n' && r != '\r' && r != '\t':
		return true
	case r >= 0x7F && r <= 0x9F:
		return true
	case r >= 0x200B && r <= 0x200F:
		return true
	case r >= 0x202A && r <= 0x202E:
		return true
	case r >= 0x2060 && r <= 0x206F:
		return true
	case r == 0xFEFF:
		return true
	case r >= 0xE0000 && r <= 0xE007F:
		return true
	default:
		return false
	}
}

// CropSanitizedText trims s to at most maxBytes on a UTF-8 rune boundary without
// splitting any [REDACTED:...] marker token.
func CropSanitizedText(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	for _, loc := range redactedRE.FindAllStringIndex(s, -1) {
		if loc[0] < cut && cut < loc[1] {
			cut = loc[0]
			break
		}
		if loc[0] >= cut {
			break
		}
	}
	return s[:cut]
}
