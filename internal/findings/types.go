package findings

import (
	"context"
	"errors"
	"time"

	"github.com/millken/deepai/pkg/agent"
	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/models"
)

const (
	StatusOpen      = "open"
	StatusActioning = "actioning"
	StatusActioned  = "actioned"
	StatusResolved  = "resolved"
	StatusDismissed = "dismissed"

	ClusterStatusActive           = "active"
	ClusterStatusResolvedUpstream = "resolved_upstream"
	ClusterStatusDismissed        = "dismissed"

	TriageStatusOK    = "ok"
	TriageStatusError = "error"

	SourceManual     = "manual"
	SourceHardSignal = "hard_signal"
	SourceObserver   = "observer"
	SourceWorkflow   = "workflow"

	PlaneChat     = "chat"
	PlaneSwarm    = "swarm"
	PlaneWorkflow = "workflow"
	PlaneSchedule = "schedule"
	PlaneManual   = "manual"

	AxisProjectDomain  = "project_domain"
	AxisAgentInvariant = "agent_invariant"

	TargetCodeOrIssue   = "code_or_issue"
	TargetProjectSkill  = "project_skill"
	TargetWorkflowGuard = "workflow_guard"
	TargetGlobalHarness = "global_harness"

	SeverityLow    = "low"
	SeverityMedium = "medium"
	SeverityHigh   = "high"

	ActionTypeSwarm     = "swarm"
	ActionTypeIssue     = "issue"
	ActionTypeSkill     = "skill"
	ActionTypeResolved  = "resolved"
	ActionTypeDismissed = "dismissed"

	SignalManualNote          = "manual_note"
	SignalRepeatedToolFailure = "repeated_tool_failure"
	SignalRunCodeDegradation  = "runcode_degradation"
	SignalTurnAbnormalEnd     = "turn_abnormal_end"
	SignalSwarmMemberAlert    = "swarm_member_alert"
	SignalWorkflowRunFailed   = "workflow_run_failed"
	SignalScheduleRunDegraded = "schedule_run_degraded"
	SignalSideObservation     = "side_observation"
	SignalUserSteerCorrection = "user_steer_correction"
	SignalWorkflowReport      = "workflow_finding"

	MaxManualNoteBytes    = 8 << 10
	MaxEventMetrics       = 32
	MaxObserverInputBytes = 16 << 10
	MaxTitleBytes         = 200
	MaxDetailBytes        = 2 << 10
	MaxEvidenceBytes      = 2 << 10
	MaxSkillBytes         = 64 << 10
	MaxSkillDescRunes     = 300
)

var (
	ErrNotFound     = errors.New("finding not found")
	ErrConflict     = errors.New("finding conflict")
	ErrInvalidInput = errors.New("invalid finding input")
	ErrTriageBusy   = errors.New("triage lease busy")
	ErrSkillExists  = errors.New("project skill already exists")
)

type disableFindingsKey struct{}

// WithDisableFindings stores the findings-suppression flag on ctx so derived
// turns, tools, and downstream runs do not self-trigger new findings.
func WithDisableFindings(ctx context.Context, disable bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, disableFindingsKey{}, disable)
}

// DisableFindingsFromContext reports whether findings collection is disabled on ctx.
func DisableFindingsFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(disableFindingsKey{}).(bool)
	return v
}

// ToolMetricSummary is a scalar-only summary of one tool execution.
// TargetKey holds Path for file tools or ArgsHash otherwise (never raw command text).
type ToolMetricSummary struct {
	ToolName   string `json:"tool_name"`
	Status     string `json:"status,omitempty"`
	Outcome    string `json:"outcome,omitempty"`
	TargetKey  string `json:"target_key,omitempty"`
	DurationMs int64  `json:"duration_ms,omitempty"`
}

// SummarizeToolMetric projects an agent.ToolResultMetric without copying plaintext arguments.
func SummarizeToolMetric(m agent.ToolResultMetric) ToolMetricSummary {
	targetKey := m.Path
	if targetKey == "" {
		targetKey = m.ArgsHash
	}
	return ToolMetricSummary{
		ToolName:   m.ToolName,
		Status:     m.Status,
		Outcome:    m.Outcome,
		TargetKey:  targetKey,
		DurationMs: m.DurationMs,
	}
}

// EventRef is the lightweight scalar reference envelope submitted on hot-path settlements.
type EventRef struct {
	Plane           string              `json:"plane"`
	BotID           string              `json:"bot_id,omitempty"`
	WorkDir         string              `json:"work_dir,omitempty"`
	SessionID       string              `json:"session_id,omitempty"`
	TurnID          string              `json:"turn_id,omitempty"`
	MsgSeqStart     int                 `json:"msg_seq_start,omitempty"`
	MsgSeqEnd       int                 `json:"msg_seq_end,omitempty"`
	SwarmID         string              `json:"swarm_id,omitempty"`
	CompletedEdge   bool                `json:"completed_edge,omitempty"`
	RunID           string              `json:"run_id,omitempty"`
	Model           string              `json:"model,omitempty"`
	TurnStatus      string              `json:"turn_status,omitempty"`
	CancelSource    string              `json:"cancel_source,omitempty"`
	ErrorKind       string              `json:"error_kind,omitempty"`
	WorkflowOutcome string              `json:"workflow_outcome,omitempty"`
	ScheduleStatus  string              `json:"schedule_status,omitempty"`
	AutoAnswers     int                 `json:"auto_answers,omitempty"`
	HadSteer        bool                `json:"had_steer,omitempty"`
	HasReviewerPost bool                `json:"has_reviewer_post,omitempty"`
	SideHintLikely  bool                `json:"side_hint_likely,omitempty"`
	Metrics         []ToolMetricSummary `json:"metrics,omitempty"`
	DisableFindings bool                `json:"disable_findings,omitempty"`
	OccurredAt      time.Time           `json:"occurred_at,omitempty"`
}

// Finding represents one persisted item in a project's findings pool.
type Finding struct {
	ID              string            `json:"id"`
	ProjectID       string            `json:"project_id"`
	ProjectDir      string            `json:"project_dir,omitempty"`
	Source          string            `json:"source"`
	Plane           string            `json:"plane"`
	SignalKind      string            `json:"signal_kind"`
	Axis            string            `json:"axis"`
	TargetHint      string            `json:"target_hint"`
	Severity        string            `json:"severity"`
	Status          string            `json:"status"`
	Title           string            `json:"title"`
	Detail          string            `json:"detail"`
	Files           []string          `json:"files,omitempty"`
	Evidence        string            `json:"evidence,omitempty"`
	Provenance      map[string]string `json:"provenance,omitempty"`
	GitHead         string            `json:"git_head,omitempty"`
	GitDirty        *bool             `json:"git_dirty,omitempty"`
	DedupKey        string            `json:"dedup_key,omitempty"`
	OccurrenceCount int               `json:"occurrence_count"`
	ClusterID       string            `json:"cluster_id,omitempty"`
	ActionType      string            `json:"action_type,omitempty"`
	ActionRef       *ActionRef        `json:"action_ref,omitempty"`
	ActionStartedAt *time.Time        `json:"action_started_at,omitempty"`
	DismissReason   string            `json:"dismiss_reason,omitempty"`
	ExportedAt      *time.Time        `json:"exported_at,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// Cluster groups related findings for a project (Phase 2 triage).
type Cluster struct {
	ID              string    `json:"id"`
	ProjectID       string    `json:"project_id"`
	Status          string    `json:"status"`
	Title           string    `json:"title"`
	Summary         string    `json:"summary,omitempty"`
	Axis            string    `json:"axis"`
	IssueURL        string    `json:"issue_url,omitempty"`
	LastCheckedHead string    `json:"last_checked_head,omitempty"`
	WorkDirDirty    bool      `json:"workdir_dirty,omitempty"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// TriageRun records one offline triage pass over a project (Phase 2).
type TriageRun struct {
	ID            string    `json:"id"`
	ProjectID     string    `json:"project_id"`
	TargetHead    string    `json:"target_head,omitempty"`
	Status        string    `json:"status"`
	SummaryMD     string    `json:"summary_md,omitempty"`
	FindingCount  int       `json:"finding_count"`
	ResolvedCount int       `json:"resolved_count"`
	CreatedAt     time.Time `json:"created_at"`
}

// ActionRef stores the target created by a one-click finding action.
type ActionRef struct {
	SessionID string `json:"session_id,omitempty"`
	SwarmID   string `json:"swarm_id,omitempty"`
	IssueURL  string `json:"issue_url,omitempty"`
	SkillPath string `json:"skill_path,omitempty"`
}

// IssueMatch describes a potentially matching open GitHub issue during preview.
type IssueMatch struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	URL    string `json:"url"`
}

// IssueActionRequest configures an issue preview or creation action.
type IssueActionRequest struct {
	Preview bool   `json:"preview,omitempty"`
	Title   string `json:"title,omitempty"`
	Body    string `json:"body,omitempty"`
}

// SkillActionRequest configures a project skill preview or write action.
type SkillActionRequest struct {
	Preview     bool   `json:"preview,omitempty"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Content     string `json:"content,omitempty"`
	Overwrite   bool   `json:"overwrite,omitempty"`
}

// ActionResult returns the outcome of an action or preview.
type ActionResult struct {
	Finding       Finding      `json:"finding"`
	ActionType    string       `json:"action_type"`
	Ref           ActionRef    `json:"ref,omitempty"`
	Preview       bool         `json:"preview,omitempty"`
	Title         string       `json:"title,omitempty"`
	Body          string       `json:"body,omitempty"`
	SkillName     string       `json:"skill_name,omitempty"`
	SkillPath     string       `json:"skill_path,omitempty"`
	Content       string       `json:"content,omitempty"`
	SimilarIssues []IssueMatch `json:"similar_issues,omitempty"`
}

// ProjectSummary summarizes a tracked project and its finding/action counts.
type ProjectSummary struct {
	ID           string         `json:"id"`
	CanonDir     string         `json:"canon_dir"`
	DisplayName  string         `json:"display_name"`
	LastGitHead  string         `json:"last_git_head,omitempty"`
	OpenCount    int            `json:"open_count"`
	ActionCounts map[string]int `json:"action_counts,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// ListOptions filters persisted findings.
type ListOptions struct {
	WorkDir   string
	ProjectID string
	Status    string // "", "open", "all", or an explicit status value
	Limit     int
	AllowDir  func(canonDir string) bool
	AllowBot  func(botID string) bool
}

// ManualNoteRequest is the explicit user-submitted finding payload.
type ManualNoteRequest struct {
	WorkDir    string   `json:"work_dir"`
	BotID      string   `json:"bot_id,omitempty"`
	SessionID  string   `json:"session_id,omitempty"`
	TurnID     string   `json:"turn_id,omitempty"`
	Title      string   `json:"title,omitempty"`
	Note       string   `json:"note"`
	Files      []string `json:"files,omitempty"`
	Evidence   string   `json:"evidence,omitempty"`
	Axis       string   `json:"axis,omitempty"`
	TargetHint string   `json:"target_hint,omitempty"`
	Severity   string   `json:"severity,omitempty"`
}

// WorkflowFindingRequest records a structured finding reported directly from a .dwf.js workflow via findings.report(...).
type WorkflowFindingRequest struct {
	WorkDir         string
	RunID           string
	WorkflowName    string
	DisableFindings bool
	Title           string
	Detail          string
	Severity        string
	Files           []string
	Evidence        string
	Category        string
	Confidence      int
	Axis            string
	TargetHint      string
	DedupKey        string
}

// TriageInput provides the read-only snapshot passed to a TriageAnalyzer.
type TriageInput struct {
	Project            ProjectSummary `json:"project"`
	Open               []Finding      `json:"open,omitempty"`
	ActiveClusters     []Cluster      `json:"active_clusters,omitempty"`
	ViewDir            string         `json:"view_dir"`
	TargetHead         string         `json:"target_head,omitempty"`
	CanResolveUpstream bool           `json:"can_resolve_upstream"`
	DirtyFiles         []string       `json:"dirty_files,omitempty"`
}

// TriageProposal is the output produced by a TriageAnalyzer run.
type TriageProposal struct {
	SummaryMD          string    `json:"summary_md,omitempty"`
	Clusters           []Cluster `json:"clusters,omitempty"`
	Findings           []Finding `json:"findings,omitempty"`
	ResolvedClusterIDs []string  `json:"resolved_cluster_ids,omitempty"`
}

// SessionMessageLoader reads persisted messages for a single turn sequence range.
type SessionMessageLoader interface {
	LoadRange(ctx context.Context, sessionID string, startSeq, endSeq int) ([]models.Message, error)
}

// SecretEnumerator lists plaintext secret values stored for botID so Stage-0/1
// scrubbing can mask them before persistence or external LLM calls.
type SecretEnumerator interface {
	ListSecretValues(ctx context.Context, botID string) ([]string, error)
}

// ModelResolver resolves model aliases to LLM providers without importing internal/bot.
type ModelResolver interface {
	Resolve(alias string) (llm.LLMProvider, string, error)
	HasModel(alias string) bool
}

// SkillValidator validates project skill content against injection, secrets, and unsafe blocks.
type SkillValidator interface {
	Validate(ctx context.Context, botID, name, content string) error
}

// SwarmBoardReader renders a swarm's public board as "[agent#channel] text" lines
// (control messages omitted), truncated once maxBytes is reached.
type SwarmBoardReader interface {
	SwarmBoardText(ctx context.Context, swarmID string, maxBytes int) (string, error)
}

// SwarmLauncher starts a fix swarm for a finding via the host orchestrator.
type SwarmLauncher interface {
	LaunchFixSwarm(ctx context.Context, f Finding, prompt string, disableFindings bool) (sessionID, swarmID string, err error)
}

// TriageAnalyzer inspects a read-only project view and proposes cluster updates.
type TriageAnalyzer interface {
	Analyze(ctx context.Context, in TriageInput) (TriageProposal, error)
}

// MetricsRecorder receives findings observability counters.
type MetricsRecorder interface {
	RecordFinding(source, axis string)
	RecordDropped(reason string)
	RecordObserverRun(status string)
	RecordAction(action string)
}
