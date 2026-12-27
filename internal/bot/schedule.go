package bot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai-deck/internal/schedule"
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/hook"
	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/workflow"
)

// AttachSchedule wires a schedule.Service into a Manager: global events flow
// one way (Service → bot-wide bus) and executions flow the other way
// (Service → Dispatcher → Manager.Send on an ordinary session turn).
func AttachSchedule(m *Manager, svc *schedule.Service) *ScheduleDispatcher {
	m.SetSchedules(svc)
	obs := &scheduleObserver{m: m, svc: svc, last: map[string]schedule.RunStatus{}, meta: map[string]scheduleMeta{}}
	// Warm the metadata cache with existing schedules so a soft-delete
	// immediately after restart still has name/notify for cancelled run_end hooks.
	if list, err := svc.List(context.Background(), "", 0); err == nil {
		for _, sch := range list {
			obs.meta[sch.ID] = scheduleMeta{botID: effectiveBotID(sch.BotID), name: sch.Name, notify: sch.Options.Notify, notifyIf: cloneNotifyIf(sch.Options.NotifyIf)}
		}
	}
	svc.SetObserver(obs)
	d := NewScheduleDispatcher(m, svc)
	d.obs = obs
	svc.SetDispatcher(d)
	go d.watchTurnEnd()
	return d
}

// watchTurnEnd wakes TryStartPending whenever ANY session's turn ends
// (design §4.1): a Run queued as session_busy behind a busy target session
// starts the moment that turn finishes, instead of waiting for the
// Scheduler's next timer sweep (up to maxWake = 1m away) — round-3 M1. The
// Manager's global bus closes on shutdown, ending this loop; it is
// deliberately NOT on d.wg because it persists nothing Wait must drain. A
// lagged subscription re-subscribes from the last seen Seq: a missed
// turn_end only delays the wake to the scheduler's periodic sweep, never
// correctness.
func (d *ScheduleDispatcher) watchTurnEnd() {
	var since int64 = -1
	for {
		sub, backlog, gap := d.m.SubscribeAll(since)
		if !gap {
			for _, e := range backlog {
				if e.Seq > since {
					since = e.Seq
				}
				if e.Type == EventTurnEnd {
					d.wakePending()
				}
			}
		}
		for e := range sub.C {
			if e.Seq > since {
				since = e.Seq
			}
			if e.Type == EventTurnEnd {
				d.wakePending()
			}
		}
		if !sub.Lagged() {
			return // bus closed: shutdown
		}
	}
}

func (d *ScheduleDispatcher) wakePending() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.svc.TryStartPending(ctx); err != nil {
		d.log.Warn("schedule: wake pending on turn_end", "err", err)
	}
	d.svc.Kick()
}

// scheduleObserver publishes schedule_* events on the global "*" bus. The
// execution process itself is deliberately NOT mirrored here: clients
// subscribe to run.session_id and see the ordinary turn events.
type scheduleObserver struct {
	m        *Manager
	svc      *schedule.Service
	mu       sync.Mutex
	last     map[string]schedule.RunStatus
	meta     map[string]scheduleMeta
	notifyWG sync.WaitGroup
}

type scheduleMeta struct {
	botID    string
	name     string
	notify   string
	notifyIf *schedule.NotifyIf
}

func cloneNotifyIf(in *schedule.NotifyIf) *schedule.NotifyIf {
	if in == nil {
		return nil
	}
	cp := *in
	return &cp
}

func (o *scheduleObserver) ScheduleChanged(sch schedule.Schedule, kind schedule.ChangeKind) {
	botID := sch.BotID
	if kind != schedule.ChangeDeleted && sch.ID != "" {
		botID = effectiveBotID(botID)
		o.mu.Lock()
		if o.meta == nil {
			o.meta = map[string]scheduleMeta{}
		}
		o.meta[sch.ID] = scheduleMeta{botID: botID, name: sch.Name, notify: sch.Options.Notify, notifyIf: cloneNotifyIf(sch.Options.NotifyIf)}
		o.mu.Unlock()
	} else if botID == "" && sch.ID != "" {
		o.mu.Lock()
		botID = o.meta[sch.ID].botID
		o.mu.Unlock()
	}
	botID = effectiveBotID(botID)
	typ := EventScheduleUpdated
	switch kind {
	case schedule.ChangeCreated:
		typ = EventScheduleCreated
	case schedule.ChangeDeleted:
		typ = EventScheduleDeleted
	}
	o.m.global.publish(Event{BotID: botID, Type: typ, Schedule: &sch, Time: time.Now().UTC()})

	if kind == schedule.ChangeCreated && sch.State == schedule.StatePendingApproval &&
		o.m.opts.Hook != nil && sch.Options.Notify != schedule.NotifyNever {
		summary := sch.Summary
		if summary == "" {
			summary = sch.Trigger.Summary(sch.Timezone)
		}
		o.m.opts.Hook.Fire(context.Background(), hook.Event{
			Kind:       hook.EventScheduleApproval,
			SessionID:  sch.CreatedBy.SessionID,
			WorkDir:    o.m.opts.WorkDir,
			ScheduleID: sch.ID,
			Message:    fmt.Sprintf("模型请求创建任务「%s」：%s", sch.Name, summary),
		})
	}
}

func (o *scheduleObserver) RunChanged(run schedule.Run) {
	o.mu.Lock()
	prev, seen := o.last[run.ID]
	if run.Status.Terminal() {
		delete(o.last, run.ID)
	} else {
		o.last[run.ID] = run.Status
	}
	botID := o.meta[run.ScheduleID].botID
	o.mu.Unlock()
	typ := EventScheduleRunUpdated
	switch {
	case run.Status.Terminal():
		typ = EventScheduleRunFinished
	case run.Status == schedule.RunRunning && (!seen || (prev != schedule.RunRunning && prev != schedule.RunWaitingInput)):
		// Only pending → running is a start; waiting_input → running is an
		// intermediate update (design §9.1).
		typ = EventScheduleRunStarted
	}
	o.m.global.publish(Event{BotID: effectiveBotID(botID), Type: typ, Run: &run, Time: time.Now().UTC()})
	if typ == EventScheduleRunStarted && run.Trigger == schedule.FireTimer && run.StartedAt != nil && !run.ScheduledFor.IsZero() {
		o.m.metrics.ObserveScheduleLag(run.StartedAt.Sub(run.ScheduledFor))
	}
	if run.Status.Terminal() {
		o.m.auditLogger().Record(AuditEntry{
			Action:  "schedule_run_end",
			BotID:   effectiveBotID(botID),
			Target:  run.ScheduleID + "/" + run.ID,
			Outcome: string(run.Status),
			Detail:  run.ErrorCode,
		})
	}
	if run.Status.Terminal() {
		o.m.metrics.ObserveScheduleRun(effectiveBotID(botID), string(run.Trigger), string(run.Status))
		if tap := o.m.FindingsTap(); tap != nil {
			tap.OnScheduleFinished(findings.EventRef{
				Plane:           findings.PlaneSchedule,
				BotID:           effectiveBotID(botID),
				WorkDir:         run.WorkDir,
				SessionID:       run.SessionID,
				TurnID:          run.TurnID,
				RunID:           run.ID,
				ScheduleStatus:  string(run.Status),
				AutoAnswers:     run.AutoAnswers,
				DisableFindings: run.DisableFindings,
				OccurredAt:      time.Now().UTC(),
			})
		}
	}

	if run.Status.Terminal() && o.m.opts.Hook != nil && o.svc != nil {
		// Dispatch asynchronously: RunChanged is called while Service.mu is
		// held, so we must NOT synchronously call back into Service.Get.
		o.notifyWG.Add(1)
		go func() {
			defer o.notifyWG.Done()
			o.notifyRunEnd(run)
		}()
	}
}

func (o *scheduleObserver) notifyRunEnd(run schedule.Run) {
	var name, notify string
	var notifyIf *schedule.NotifyIf
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if sch, err := o.svc.Get(ctx, run.ScheduleID); err == nil {
		name, notify, notifyIf = sch.Name, sch.Options.Notify, cloneNotifyIf(sch.Options.NotifyIf)
		o.mu.Lock()
		if o.meta == nil {
			o.meta = map[string]scheduleMeta{}
		}
		o.meta[run.ScheduleID] = scheduleMeta{botID: effectiveBotID(sch.BotID), name: name, notify: notify, notifyIf: notifyIf}
		o.mu.Unlock()
	} else {
		// Fall back to cached metadata: Delete soft-deletes the schedule before
		// this async goroutine runs, causing Get to return not_found.
		o.mu.Lock()
		cached, ok := o.meta[run.ScheduleID]
		o.mu.Unlock()
		if !ok {
			o.m.log.Warn("bot: lookup schedule for run_end notification failed", "schedule", run.ScheduleID, "run", run.ID, "err", err)
			return
		}
		name, notify, notifyIf = cached.name, cached.notify, cached.notifyIf
	}
	if !schedule.ShouldNotify(notify, notifyIf, run.Status, run.Output) {
		return
	}
	msg := formatScheduleRunMessage(name, run)
	o.m.opts.Hook.Fire(context.Background(), hook.Event{
		Kind:       hook.EventScheduleRunEnd,
		SessionID:  run.SessionID,
		WorkDir:    o.m.opts.WorkDir,
		ScheduleID: run.ScheduleID,
		RunID:      run.ID,
		Message:    msg,
	})
}

// shouldNotifyRunEnd implements the notify policy matrix in design §10:
//   - skipped: never notifies
//   - never: never notifies
//   - on_failure: failed, timed_out, missed
//   - always (default): completed, failed, timed_out, missed, cancelled
func shouldNotifyRunEnd(notify string, status schedule.RunStatus) bool {
	if status == schedule.RunSkipped || notify == schedule.NotifyNever {
		return false
	}
	switch notify {
	case schedule.NotifyOnFailure:
		return status == schedule.RunFailed || status == schedule.RunTimedOut || status == schedule.RunMissed
	default: // NotifyAlways or empty
		return status == schedule.RunCompleted || status == schedule.RunFailed ||
			status == schedule.RunTimedOut || status == schedule.RunMissed || status == schedule.RunCancelled
	}
}

func formatScheduleRunMessage(name string, run schedule.Run) string {
	switch run.Status {
	case schedule.RunCompleted:
		if out := strings.TrimSpace(run.Output); out != "" {
			return fmt.Sprintf("「%s」完成：%s", name, truncateRunes(out, 500))
		}
		return fmt.Sprintf("「%s」完成", name)
	case schedule.RunFailed:
		return fmt.Sprintf("「%s」失败：%s", name, truncateRunes(firstNonEmpty(run.Error, run.ErrorCode, "unknown error"), 500))
	case schedule.RunTimedOut:
		return fmt.Sprintf("「%s」超时：%s", name, truncateRunes(firstNonEmpty(run.Error, "timed_out"), 500))
	case schedule.RunMissed:
		return fmt.Sprintf("「%s」错过执行（%s）", name, firstNonEmpty(run.ErrorCode, "missed"))
	case schedule.RunCancelled:
		return fmt.Sprintf("「%s」已取消", name)
	default:
		return fmt.Sprintf("「%s」%s", name, run.Status)
	}
}

func hookSummary(prefix, output, errText string) string {
	body := firstNonEmpty(strings.TrimSpace(errText), strings.TrimSpace(output))
	if body == "" {
		return prefix
	}
	return prefix + "：" + truncateRunes(body, 500)
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// ScheduleDispatcher implements schedule.Dispatcher by starting one ordinary
// turn in the task's session. Fire returns as soon as Manager.Send hands back
// the Turn handle; a goroutine waits for Done() and reports the final state
// through Service.FinishRun.
type ScheduleDispatcher struct {
	m   *Manager
	svc *schedule.Service
	obs *scheduleObserver
	log *slog.Logger

	wg sync.WaitGroup

	mu     sync.Mutex
	active map[string]*scheduledRun
}

// scheduledRun is the in-process state of one dispatched execution. The
// Dispatcher needs it to remember the exact TurnID and why a run was cancelled
// (replace vs client); answer_timeout failures are recorded on the turn's own hooks.
type scheduledRun struct {
	turnID         string
	workflowRunID  string
	workflowCancel func(runID string) error
	cancelReason   schedule.CancelReason
}

// NewScheduleDispatcher builds a Dispatcher over a Manager.
func NewScheduleDispatcher(m *Manager, svc *schedule.Service) *ScheduleDispatcher {
	return &ScheduleDispatcher{m: m, svc: svc, log: slog.Default(), active: map[string]*scheduledRun{}}
}

// Fire starts a run and returns immediately. The execution budget, the
// per-run tool-call limit and the question hooks travel through SendOptions;
// the Manager owns the pausable turnClock, so the Dispatcher no longer runs
// a competing timer (design §7.2).
func (d *ScheduleDispatcher) Fire(ctx context.Context, sch schedule.Schedule, run schedule.Run) (string, string, error) {
	botID := effectiveBotID(sch.BotID)
	profile, err := d.m.GetBot(ctx, botID)
	if err != nil {
		return "", "", fmt.Errorf("schedule bot %q: %w", botID, err)
	}
	if !profile.Enabled || d.m.IsBotDeleting(botID) {
		return "", "", schedule.ErrBotDisabled
	}
	rawPrompt := strings.TrimSpace(sch.Prompt)
	if strings.TrimSpace(run.PromptOverride) != "" {
		rawPrompt = strings.TrimSpace(run.PromptOverride)
	}
	if wf := d.m.Workflow(); wf != nil {
		if spec, isWF, parseErr := parseWorkflowCommand(rawPrompt); isWF {
			return d.fireWorkflow(ctx, wf, sch, run, spec, parseErr)
		}
	}
	sessionID, err := d.resolveSession(sch, run)
	if err != nil {
		if errors.Is(err, ErrBotDisabled) {
			return "", "", schedule.ErrBotDisabled
		}
		return "", "", err
	}
	timeout := runTimeout(sch.Options.Timeout)
	hooks := newScheduleQuestionHooks(d, d.svc, sch, run, sessionID)
	content := scheduledMessage(sch, run)
	req := SendRequest{Content: content, Model: sch.Options.Model}
	effectiveDisable := run.DisableFindings || sch.Options.DisableFindings
	opts := SendOptions{
		ScheduleID:               sch.ID,
		RunID:                    run.ID,
		Timeout:                  timeout,
		MaxToolCalls:             sch.Options.MaxToolCalls,
		ToolAllowlist:            sch.Options.ToolAllowlist,
		DisableFindings:          effectiveDisable,
		transientDisableFindings: !sch.Options.DisableFindings,
		Hooks:                    hooks,
		Metadata: map[string]string{
			"schedule_id": sch.ID,
			"run_id":      run.ID,
			"source":      "schedule",
		},
	}
	turn, err := d.m.SendForBot(botID, sessionID, req, opts)
	if err != nil {
		// A dedicated session may have been deleted by the user; recreate it
		// lazily (docs/BOT_SCHEDULER_DESIGN.md §6).
		if errors.Is(err, ErrNotFound) && sch.Options.SessionMode != schedule.SessionOrigin {
			sessionID, err = d.createSession(sch)
			if err != nil {
				if errors.Is(err, ErrBotDisabled) {
					return "", "", schedule.ErrBotDisabled
				}
				return "", "", err
			}
			hooks.setSessionID(sessionID)
			turn, err = d.m.SendForBot(botID, sessionID, req, opts)
		}
		if err != nil {
			if errors.Is(err, ErrBotDisabled) {
				return "", "", schedule.ErrBotDisabled
			}
			if errors.Is(err, ErrBusy) || errors.Is(err, ErrClosed) {
				return "", "", schedule.ErrBusy
			}
			var locked *models.ErrSessionLocked
			if errors.As(err, &locked) {
				return "", "", schedule.ErrBusy
			}
			return "", "", err
		}
	}
	sr := &scheduledRun{turnID: turn.ID}
	d.mu.Lock()
	d.active[run.ID] = sr
	d.mu.Unlock()

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer func() {
			d.mu.Lock()
			delete(d.active, run.ID)
			d.mu.Unlock()
		}()
		<-turn.Done()
		sum := turn.Summary()
		out := outcomeFromSummary(sum)
		d.mu.Lock()
		reason := sr.cancelReason
		d.mu.Unlock()
		out = finalizeOutcome(out, sum, d.m.Closing(), hooks.failureReason(), reason, timeout)
		if _, err := d.svc.FinishRun(context.Background(), run.ID, out); err != nil {
			d.log.Warn("bot: finish schedule run", "run", run.ID, "err", err)
		}
	}()
	return sessionID, turn.ID, nil
}

// finalizeOutcome attributes a cancelled turn to its first cause. A genuine
// shutdown cancellation carries cancel_source=shutdown; only an unattributed
// cancellation that happens while the Manager is closing falls back to
// bot_shutdown, so a client cancellation started before the shutdown keeps
// its cancelled state (review L4).
func finalizeOutcome(out schedule.Outcome, sum *TurnSummary, closing bool, failure string, reason schedule.CancelReason, timeout time.Duration) schedule.Outcome {
	switch {
	case failure != "" && out.Status == schedule.RunCancelled:
		out.Status, out.ErrorCode, out.Error = schedule.RunFailed, "answer_timeout", failure
	case sum != nil && sum.CancelSource == string(cancelSourceShutdown):
		out.Status, out.ErrorCode = schedule.RunFailed, "bot_shutdown"
		out.Error = "bot shut down while the run was active"
	case sum != nil && sum.CancelSource == "" && closing && out.Status == schedule.RunCancelled:
		out.Status, out.ErrorCode = schedule.RunFailed, "bot_shutdown"
		out.Error = "bot shut down while the run was active"
	case reason == schedule.CancelReplaced && out.Status == schedule.RunCancelled:
		out.ErrorCode, out.Error = "replaced", "replaced by a newer run"
	}
	if out.Status == schedule.RunTimedOut && out.Error == "" {
		out.Error = "run exceeded " + timeout.String()
	}
	return out
}

func runTimeout(s string) time.Duration {
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return d
	}
	return 30 * time.Minute
}

// Cancel only emits the cancellation; the terminal state still comes from
// the turn_end callback above. The source is recorded on turn_end so the Run
// can distinguish a user cancellation from a shutdown or an overlap replace.
func (d *ScheduleDispatcher) Cancel(run schedule.Run, reason schedule.CancelReason) error {
	d.mu.Lock()
	sr := d.active[run.ID]
	if sr != nil {
		sr.cancelReason = reason
	}
	var wfRunID string
	var wfCancel func(string) error
	if sr != nil && sr.workflowRunID != "" {
		wfRunID = sr.workflowRunID
		wfCancel = sr.workflowCancel
	}
	turnID := strings.TrimSpace(run.TurnID)
	if sr != nil && turnID == "" {
		turnID = sr.turnID
	}
	d.mu.Unlock()

	if wfRunID != "" && wfCancel != nil {
		if err := wfCancel(wfRunID); err != nil && !errors.Is(err, wfsvc.ErrRunNotFound) {
			return err
		}
		return nil
	}
	if run.SessionID == "" {
		return nil
	}
	if turnID == "" {
		return nil
	}
	src := cancelSourceClient
	switch reason {
	case schedule.CancelReplaced, schedule.CancelScheduler:
		src = cancelSourceScheduler
	case schedule.CancelShutdown:
		src = cancelSourceShutdown
	}
	err := d.m.cancelTurnWithSource(run.SessionID, turnID, src)
	if errors.Is(err, ErrNotRunning) {
		return nil
	}
	return err
}

type workflowCommandSpec struct {
	name        string
	args        map[string]string
	dryRun      bool
	model       string
	concurrency int
	timeout     time.Duration
	workDir     string
}

func parseWorkflowCommand(prompt string) (workflowCommandSpec, bool, error) {
	trimmed := strings.TrimSpace(prompt)
	if trimmed != "/workflow run" && !strings.HasPrefix(trimmed, "/workflow run ") && !strings.HasPrefix(trimmed, "/workflow run\t") {
		return workflowCommandSpec{}, false, nil
	}
	tokens, err := splitShellArgs(strings.TrimSpace(strings.TrimPrefix(trimmed, "/workflow run")))
	if err != nil {
		return workflowCommandSpec{}, true, fmt.Errorf("parse /workflow run command: %w", err)
	}
	spec := workflowCommandSpec{args: map[string]string{}}
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		switch {
		case tok == "--dry-run":
			spec.dryRun = true
		case strings.HasPrefix(tok, "--dry-run="):
			b, berr := strconv.ParseBool(strings.TrimPrefix(tok, "--dry-run="))
			if berr != nil {
				return spec, true, fmt.Errorf("invalid --dry-run value: %w", berr)
			}
			spec.dryRun = b
		case tok == "--model":
			if i+1 >= len(tokens) {
				return spec, true, errors.New("--model requires a value")
			}
			i++
			spec.model = tokens[i]
		case strings.HasPrefix(tok, "--model="):
			spec.model = strings.TrimPrefix(tok, "--model=")
		case tok == "--concurrency":
			if i+1 >= len(tokens) {
				return spec, true, errors.New("--concurrency requires a value")
			}
			i++
			n, nerr := strconv.Atoi(tokens[i])
			if nerr != nil || n < 1 {
				return spec, true, fmt.Errorf("invalid --concurrency value %q", tokens[i])
			}
			spec.concurrency = n
		case strings.HasPrefix(tok, "--concurrency="):
			val := strings.TrimPrefix(tok, "--concurrency=")
			n, nerr := strconv.Atoi(val)
			if nerr != nil || n < 1 {
				return spec, true, fmt.Errorf("invalid --concurrency value %q", val)
			}
			spec.concurrency = n
		case tok == "--timeout":
			if i+1 >= len(tokens) {
				return spec, true, errors.New("--timeout requires a value")
			}
			i++
			dur, derr := time.ParseDuration(tokens[i])
			if derr != nil || dur <= 0 {
				return spec, true, fmt.Errorf("invalid --timeout value %q", tokens[i])
			}
			spec.timeout = dur
		case strings.HasPrefix(tok, "--timeout="):
			val := strings.TrimPrefix(tok, "--timeout=")
			dur, derr := time.ParseDuration(val)
			if derr != nil || dur <= 0 {
				return spec, true, fmt.Errorf("invalid --timeout value %q", val)
			}
			spec.timeout = dur
		case tok == "--workdir":
			if i+1 >= len(tokens) {
				return spec, true, errors.New("--workdir requires a value")
			}
			i++
			spec.workDir = tokens[i]
		case strings.HasPrefix(tok, "--workdir="):
			spec.workDir = strings.TrimPrefix(tok, "--workdir=")
		case strings.HasPrefix(tok, "--"):
			return spec, true, fmt.Errorf("unknown flag %q in /workflow run", tok)
		case spec.name == "":
			spec.name = tok
		default:
			k, v, ok := strings.Cut(tok, "=")
			if !ok || strings.TrimSpace(k) == "" {
				return spec, true, fmt.Errorf("expected key=val argument, got %q", tok)
			}
			spec.args[strings.TrimSpace(k)] = v
		}
	}
	if spec.name == "" {
		return spec, true, errors.New("/workflow run requires a workflow name")
	}
	return spec, true, nil
}

func splitShellArgs(input string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	var quote rune
	escaped := false

	for _, r := range input {
		if escaped {
			cur.WriteRune(r)
			escaped = false
			inToken = true
			continue
		}
		if r == '\\' && quote != '\'' {
			escaped = true
			inToken = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
			continue
		}
		switch r {
		case '"', '\'':
			quote = r
			inToken = true
		case ' ', '\t', '\n', '\r':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteRune(r)
			inToken = true
		}
	}
	if escaped {
		return nil, errors.New("dangling escape character")
	}
	if quote != 0 {
		return nil, errors.New("unterminated quote")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}

func (d *ScheduleDispatcher) fireWorkflow(ctx context.Context, wf *wfsvc.Manager, sch schedule.Schedule, run schedule.Run, spec workflowCommandSpec, parseErr error) (string, string, error) {
	if parseErr != nil {
		return "", "", parseErr
	}
	workDir := firstNonEmpty(spec.workDir, sch.WorkDir, d.m.opts.WorkDir)
	timeout := spec.timeout
	if timeout <= 0 {
		timeout = runTimeout(sch.Options.Timeout)
	}
	timeoutSeconds := int(timeout.Seconds())
	if timeout > 0 && timeoutSeconds == 0 {
		timeoutSeconds = 1
	}

	rv, err := wf.StartRun(ctx, wfsvc.RunRequest{
		WorkDir:         workDir,
		Name:            spec.name,
		Args:            spec.args,
		DryRun:          spec.dryRun,
		Concurrency:     spec.concurrency,
		TimeoutSeconds:  timeoutSeconds,
		Model:           spec.model,
		TriggerSource:   "schedule",
		DisableFindings: run.DisableFindings || sch.Options.DisableFindings,
	})
	if err != nil {
		return "", "", err
	}

	sr := &scheduledRun{
		workflowRunID:  rv.RunID,
		workflowCancel: wf.CancelRun,
	}
	d.mu.Lock()
	d.active[run.ID] = sr
	d.mu.Unlock()

	d.wg.Go(func() {
		defer func() {
			d.mu.Lock()
			delete(d.active, run.ID)
			d.mu.Unlock()
		}()
		runCtx, cancelRun := context.WithTimeout(d.m.baseCtx, timeout)
		defer cancelRun()

		finalView, werr := wf.WaitRun(runCtx, rv.RunID)
		if werr != nil {
			_ = wf.CancelRun(rv.RunID)
			d.mu.Lock()
			reason := sr.cancelReason
			d.mu.Unlock()
			out := workflowWaitErrOutcome(rv.RunID, werr, d.m.Closing(), reason, timeout)
			if _, ferr := d.svc.FinishRun(context.Background(), run.ID, out); ferr != nil {
				d.log.Warn("bot: finish scheduled workflow run", "run", run.ID, "workflow_run", rv.RunID, "err", ferr)
			}
			return
		}
		d.mu.Lock()
		reason := sr.cancelReason
		d.mu.Unlock()
		out := outcomeFromWorkflow(finalView, d.m.Closing(), reason, timeout)
		if _, ferr := d.svc.FinishRun(context.Background(), run.ID, out); ferr != nil {
			d.log.Warn("bot: finish scheduled workflow run", "run", run.ID, "workflow_run", rv.RunID, "err", ferr)
		}
	})
	return "", rv.RunID, nil
}

func workflowWaitErrOutcome(wfRunID string, err error, closing bool, reason schedule.CancelReason, timeout time.Duration) schedule.Outcome {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return schedule.Outcome{
			Status:    schedule.RunTimedOut,
			ErrorCode: "timed_out",
			Error:     fmt.Sprintf("workflow %s exceeded %s", wfRunID, timeout),
		}
	case closing:
		return schedule.Outcome{
			Status:    schedule.RunFailed,
			ErrorCode: "bot_shutdown",
			Error:     "bot shut down while the workflow run was active",
		}
	case reason == schedule.CancelReplaced:
		return schedule.Outcome{
			Status:    schedule.RunCancelled,
			ErrorCode: "replaced",
			Error:     "replaced by a newer run",
		}
	case errors.Is(err, context.Canceled):
		return schedule.Outcome{
			Status:    schedule.RunCancelled,
			ErrorCode: "cancelled",
			Error:     fmt.Sprintf("workflow %s cancelled", wfRunID),
		}
	default:
		return schedule.Outcome{
			Status:    schedule.RunFailed,
			ErrorCode: "workflow_error",
			Error:     err.Error(),
		}
	}
}

func outcomeFromWorkflow(v *wfsvc.RunView, closing bool, reason schedule.CancelReason, timeout time.Duration) schedule.Outcome {
	if v == nil {
		return schedule.Outcome{Status: schedule.RunFailed, ErrorCode: "missing_summary", Error: "workflow ended without a summary"}
	}
	var summaryParts []string
	summaryParts = append(summaryParts, fmt.Sprintf("workflow run %s (%s)", v.RunID, v.Outcome))
	if v.DurationMS > 0 {
		summaryParts = append(summaryParts, fmt.Sprintf("duration=%dms", v.DurationMS))
	}
	if v.TotalTokens > 0 {
		summaryParts = append(summaryParts, fmt.Sprintf("tokens=%d", v.TotalTokens))
	}
	if v.PrimaryArtifact != "" {
		summaryParts = append(summaryParts, fmt.Sprintf("artifact=%s", v.PrimaryArtifact))
	}
	out := schedule.Outcome{
		Output:    strings.Join(summaryParts, " · "),
		Error:     v.Error,
		ToolCalls: int(v.AgentCalls + v.WorldCalls),
		Usage: map[string]any{
			"prompt_tokens":     v.PromptTokens,
			"completion_tokens": v.CompletionTokens,
			"total_tokens":      v.TotalTokens,
			"agent_calls":       v.AgentCalls,
			"world_calls":       v.WorldCalls,
		},
	}
	switch v.Outcome {
	case workflow.OutcomeOK:
		out.Status = schedule.RunCompleted
	case workflow.OutcomeCancelled:
		switch {
		case closing:
			out.Status, out.ErrorCode = schedule.RunFailed, "bot_shutdown"
			out.Error = "bot shut down while the workflow run was active"
		case reason == schedule.CancelReplaced:
			out.Status, out.ErrorCode = schedule.RunCancelled, "replaced"
			out.Error = "replaced by a newer run"
		default:
			out.Status, out.ErrorCode = schedule.RunCancelled, "cancelled"
		}
	case workflow.OutcomeTimeout:
		out.Status, out.ErrorCode = schedule.RunTimedOut, "timed_out"
		if out.Error == "" {
			out.Error = "run exceeded " + timeout.String()
		}
	default:
		out.Status, out.ErrorCode = schedule.RunFailed, string(v.Outcome)
		if out.Error == "" {
			out.Error = fmt.Sprintf("workflow ended with outcome %s", v.Outcome)
		}
	}
	return out
}

// Wait lets shutdown drain the turn_end and async run_end notification
// callbacks before the database and hook dispatcher are closed.
func (d *ScheduleDispatcher) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		if d.obs != nil {
			d.obs.notifyWG.Wait()
		}
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *ScheduleDispatcher) resolveSession(sch schedule.Schedule, run schedule.Run) (string, error) {
	switch sch.Options.SessionMode {
	case schedule.SessionNew:
		return d.createSession(sch)
	case schedule.SessionOrigin:
		if sch.CreatedBy.SessionID != "" {
			return sch.CreatedBy.SessionID, nil
		}
		// A task created over REST has no origin session; fall back to a
		// dedicated one instead of failing the run.
		if sch.SessionID != "" {
			return sch.SessionID, nil
		}
		return d.createSession(sch)
	default: // dedicated
		if sch.SessionID != "" {
			return sch.SessionID, nil
		}
		return d.createSession(sch)
	}
}

func (d *ScheduleDispatcher) createSession(sch schedule.Schedule) (string, error) {
	info, err := d.m.CreateSessionForBot(effectiveBotID(sch.BotID), CreateSessionRequest{Title: "⏰ " + sch.Name})
	if err != nil {
		return "", fmt.Errorf("create schedule session: %w", err)
	}
	return info.ID, nil
}

func scheduledMessage(sch schedule.Schedule, run schedule.Run) string {
	loc, err := schedule.Location(sch.Timezone)
	if err != nil {
		loc = time.UTC
	}
	local := run.ScheduledFor.In(loc).Format("2006-01-02 15:04")
	prefix := "[定时任务]"
	switch run.Trigger {
	case schedule.FireWebhook:
		prefix = "[Webhook 触发]"
	case schedule.FireChain:
		prefix = "[任务链触发]"
	}
	header := fmt.Sprintf("%s %s · 第 %d 次 · 触发时间 %s (%s)",
		prefix, sch.Name, run.Seq, local, sch.Timezone)
	body := strings.TrimSpace(sch.Prompt)
	if strings.TrimSpace(run.PromptOverride) != "" {
		body = strings.TrimSpace(run.PromptOverride)
	}
	if sch.Options.NotifyIf != nil && sch.Options.NotifyIf.Mode == schedule.NotifyIfMarker {
		marker := strings.TrimSpace(sch.Options.NotifyIf.Pattern)
		if marker == "" {
			marker = schedule.DefaultNotifyMarker
		}
		body += fmt.Sprintf("\n\n（通知约定：若本次检查无异常、无需打扰用户，请直接以 %s 开头回复。）", marker)
	}
	return header + "\n\n" + body
}

// outcomeFromSummary maps a turn_end status onto a Run terminal state.
func outcomeFromSummary(sum *TurnSummary) schedule.Outcome {
	if sum == nil {
		return schedule.Outcome{Status: schedule.RunFailed, Error: "turn ended without a summary", ErrorCode: "missing_summary"}
	}
	out := schedule.Outcome{
		Output: sum.FinalOutput, Error: sum.Error, ToolCalls: sum.ToolCalls,
	}
	switch sum.Status {
	case TurnCompleted:
		out.Status = schedule.RunCompleted
	case TurnCancelled:
		out.Status, out.ErrorCode = schedule.RunCancelled, "cancelled"
	case TurnTimedOut:
		out.Status, out.ErrorCode = schedule.RunTimedOut, "timed_out"
	default:
		out.Status, out.ErrorCode = schedule.RunFailed, "turn_failed"
	}
	if sum.Usage != nil {
		if raw, err := json.Marshal(sum.Usage); err == nil {
			var usage map[string]any
			if json.Unmarshal(raw, &usage) == nil {
				out.Usage = usage
			}
		}
	}
	return out
}
