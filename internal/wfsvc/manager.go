package wfsvc

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/agent"
	"github.com/millken/deepai/pkg/claudeplugin"
	"github.com/millken/deepai/pkg/config"
	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/runcode"
	"github.com/millken/deepai/pkg/sandbox"
	"github.com/millken/deepai/pkg/skill"
	"github.com/millken/deepai/pkg/subagent"
	"github.com/millken/deepai/pkg/tools"
	"github.com/millken/deepai/pkg/tools/builtin"
	"github.com/millken/deepai/pkg/workflow"
	"github.com/millken/deepai/pkg/workflowauthor"
)

// WireEvent kinds emitted via Options.OnEvent.
const (
	EventRunStarted  = "workflow_run_started"
	EventRunEvent    = "workflow_event"
	EventRunFinished = "workflow_run_finished"
	EventAuthorEvent = "workflow_author_event"
)

const (
	maxRetainedFinishedRuns  = 100
	heartbeatThrottle        = 2 * time.Second
	subagentProgressThrottle = 750 * time.Millisecond
	runStartupTimeout        = 5 * time.Second
	runRequestFile           = "request.json"
	eventsScanMaxTokenSize   = 4 << 20 // 4 MiB
)

var (
	ErrRunNotFound      = errors.New("workflow run not found")
	ErrRunActive        = errors.New("cannot delete an active workflow run; cancel it first")
	ErrInvalidPath      = errors.New("invalid workflow path")
	ErrWorkflowNotFound = errors.New("workflow not found")
	ErrWorkflowExists   = errors.New("global workflow already exists")

	safeWorkflowNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
)

// WireEvent is published to Options.OnEvent whenever a workflow run starts,
// emits a runtime event, or finishes. It is never invoked while holding Manager.mu.
type WireEvent struct {
	Kind    string `json:"kind"`
	RunID   string `json:"run_id"`
	WorkDir string `json:"work_dir"`
	Payload any    `json:"payload"`
}

// Options configures a workflow service Manager.
type Options struct {
	DefaultWorkDir  string
	Models          *llm.ModelRegistry
	Tools           *tools.Registry
	PluginAgentDirs []string
	ContextWindow   int
	ReasoningEffort string
	Temperature     *float64
	SandboxBaseDir  string
	Logger          *slog.Logger
	OnEvent         func(WireEvent)
	RecordFinding   func(ctx context.Context, workDir, runID, workflowName string, disableFindings bool, item workflow.FindingInput) (string, error)
}

// WorkflowDescriptor describes a discovered .dwf.js script.
type WorkflowDescriptor struct {
	Name            string          `json:"name"`
	Path            string          `json:"path"`
	Source          string          `json:"source"` // "project" | "global"
	Description     string          `json:"description,omitempty"`
	Header          workflow.Header `json:"header"`
	Valid           bool            `json:"valid"`
	ValidationError string          `json:"validation_error,omitempty"`
}

// ScriptDetail extends WorkflowDescriptor with full source code and validation details.
type ScriptDetail struct {
	WorkflowDescriptor
	SourceCode string                    `json:"source_code"`
	Validation workflow.ValidationReport `json:"validation"`
}

// RunRequest configures starting a workflow execution.
type RunRequest struct {
	WorkDir         string            `json:"work_dir,omitempty"`
	Name            string            `json:"name"`
	Args            map[string]string `json:"args,omitempty"`
	DryRun          bool              `json:"dry_run,omitempty"`
	Concurrency     int               `json:"concurrency,omitempty"`
	MaxTokensBudget int64             `json:"max_tokens_budget,omitempty"`
	TimeoutSeconds  int               `json:"timeout_seconds,omitempty"`
	Model           string            `json:"model,omitempty"`
	TriggerSource   string            `json:"trigger_source,omitempty"` // "api" | "ui" | "schedule" | "agent" | "cli"
	DisableFindings bool              `json:"disable_findings,omitempty"`
}

// RunView is the REST/UI representation of a live or historical workflow run.
type RunView struct {
	RunID            string                    `json:"run_id"`
	ShortID          string                    `json:"short_id"`
	Name             string                    `json:"name"`
	WorkDir          string                    `json:"work_dir"`
	OutDir           string                    `json:"out_dir"`
	Outcome          workflow.Outcome          `json:"outcome"`
	Error            string                    `json:"error,omitempty"`
	Phase            string                    `json:"phase,omitempty"`
	TriggerSource    string                    `json:"trigger_source,omitempty"`
	DisableFindings  bool                      `json:"disable_findings,omitempty"`
	StartedAt        time.Time                 `json:"started_at"`
	FinishedAt       time.Time                 `json:"finished_at,omitempty"`
	DurationMS       int64                     `json:"duration_ms"`
	PromptTokens     int64                     `json:"prompt_tokens"`
	CompletionTokens int64                     `json:"completion_tokens"`
	TotalTokens      int64                     `json:"total_tokens"`
	AgentCalls       int64                     `json:"agent_calls"`
	WorldCalls       int64                     `json:"world_calls"`
	FindingsRecorded int64                     `json:"findings_recorded,omitempty"`
	PrimaryArtifact  string                    `json:"primary_artifact,omitempty"`
	Artifacts        []workflow.ArtifactRecord `json:"artifacts,omitempty"`
	Request          *RunRequest               `json:"request,omitempty"`
	EventCount       int                       `json:"event_count"`
	Live             bool                      `json:"live"`
}

// AuthorRequest configures authoring a new workflow script via workflowauthor.Author.
type AuthorRequest struct {
	WorkDir    string `json:"work_dir,omitempty"`
	Goal       string `json:"goal"`
	OutputPath string `json:"output_path,omitempty"`
	Model      string `json:"model,omitempty"`
}

// AuthorResult is returned after authoring a workflow script.
type AuthorResult struct {
	OutputPath string                     `json:"output_path"`
	Response   string                     `json:"response"`
	Validation *workflow.ValidationReport `json:"validation,omitempty"`
}

// PromoteRequest configures promoting a project workflow to ~/.deepai/workflows/.
type PromoteRequest struct {
	WorkDir    string `json:"work_dir,omitempty"`
	Name       string `json:"name"`
	TargetName string `json:"target_name,omitempty"`
	Overwrite  bool   `json:"overwrite,omitempty"`
	Move       bool   `json:"move,omitempty"`
}

type executorBuildResult struct {
	executor subagent.Executor
	cleanup  func()
}

type descriptorCacheKey struct {
	workDir string
	path    string
	modNano int64
	size    int64
}

type liveRun struct {
	view            RunView
	cancel          context.CancelFunc
	done            chan struct{}
	registered      bool
	events          []workflow.Event
	pendingEvents   []workflow.Event
	lastHeartbeat   time.Time
	lastSubProgress map[string]time.Time
}

// Manager owns workflow discovery, validation, authoring, live execution,
// historical run inspection, and safe artifact reading.
type Manager struct {
	opts Options
	log  *slog.Logger

	baseCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	descMu    sync.Mutex
	descCache map[descriptorCacheKey]WorkflowDescriptor

	mu            sync.Mutex
	runs          map[string]*liveRun
	finishedOrder []string

	// Test hook to override executor creation without touching external LLMs.
	newExecutorFn func(workDir, modelOverride string) (executorBuildResult, error)
}

// NewManager creates a workflow service Manager.
func NewManager(opts Options) (*Manager, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.DefaultWorkDir != "" {
		abs, err := filepath.Abs(opts.DefaultWorkDir)
		if err != nil {
			return nil, fmt.Errorf("resolve DefaultWorkDir: %w", err)
		}
		opts.DefaultWorkDir = abs
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		opts:      opts,
		log:       opts.Logger,
		baseCtx:   ctx,
		cancel:    cancel,
		descCache: make(map[descriptorCacheKey]WorkflowDescriptor),
		runs:      make(map[string]*liveRun),
	}
	m.newExecutorFn = m.buildExecutor
	return m, nil
}

// Close cancels all active runs and waits for their goroutines to finish.
func (m *Manager) Close() {
	m.cancel()
	m.mu.Lock()
	var cancels []context.CancelFunc
	for _, r := range m.runs {
		if r.view.Live && r.cancel != nil {
			cancels = append(cancels, r.cancel)
		}
	}
	m.mu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	m.wg.Wait()
}

func (m *Manager) resolveWorkDir(workDir string) (string, error) {
	wd := cmp.Or(strings.TrimSpace(workDir), m.opts.DefaultWorkDir)
	if wd == "" {
		return "", errors.New("work_dir is required")
	}
	return filepath.Abs(wd)
}

func isBlockedWorkflowAgentTool(name string) bool {
	switch name {
	case "save_bot_skill", "update_bot_persona", "schedule", "ask_clarification", "task", "workflow_run", "workflow_author", "workflow_promote":
		return true
	default:
		return false
	}
}

func (m *Manager) availableTools() []models.Tool {
	if m.opts.Tools == nil {
		return nil
	}
	base := m.opts.Tools.List()
	out := make([]models.Tool, 0, len(base)+2)
	seen := make(map[string]bool, len(base)+2)
	for _, t := range base {
		if isBlockedWorkflowAgentTool(t.Name) {
			continue
		}
		out = append(out, t)
		seen[t.Name] = true
	}
	if !seen["run_code"] {
		out = append(out, runcode.RunCodeTool())
	}
	if !seen["recall_output"] {
		out = append(out, builtin.RecallOutputTool(agent.DefaultOffloadDir()))
	}
	if !seen["skill"] {
		out = append(out, skill.SkillToolWithRegistry(skill.NewRegistry()))
	}
	return out
}

func (m *Manager) workflowToolRegistry(skillReg *skill.Registry) *tools.Registry {
	reg := tools.NewRegistry()
	if m.opts.Tools == nil {
		return reg
	}
	seen := make(map[string]bool)
	for _, t := range m.opts.Tools.List() {
		if isBlockedWorkflowAgentTool(t.Name) {
			continue
		}
		if err := reg.Register(t); err == nil {
			seen[t.Name] = true
		}
	}
	if !seen["run_code"] {
		_ = reg.Register(runcode.RunCodeTool())
	}
	if !seen["recall_output"] {
		_ = reg.Register(builtin.RecallOutputTool(agent.DefaultOffloadDir()))
	}
	if skillReg != nil && skillReg.Count() > 0 && !seen["skill"] {
		_ = reg.Register(skill.SkillToolWithRegistry(skillReg))
	}
	return reg
}

func (m *Manager) pluginDirsFor(workDir string) (agentDirs []string, skillRoots []string) {
	agentDirs = slices.Clone(m.opts.PluginAgentDirs)
	if strings.TrimSpace(workDir) == "" {
		return agentDirs, nil
	}
	plugins, _ := claudeplugin.Discover(workDir)
	for _, p := range plugins {
		if ad := p.AgentDir(); ad != "" && !slices.Contains(agentDirs, ad) {
			agentDirs = append(agentDirs, ad)
		}
		if sr := p.SkillRoot(); sr != "" && !slices.Contains(skillRoots, sr) {
			skillRoots = append(skillRoots, sr)
		}
	}
	return agentDirs, skillRoots
}

func (m *Manager) pluginAgentDirsFor(workDir string) []string {
	agentDirs, _ := m.pluginDirsFor(workDir)
	return agentDirs
}

func (m *Manager) validateModelFn() func(string) error {
	if m.opts.Models == nil {
		return nil
	}
	return func(alias string) error {
		alias = strings.TrimSpace(alias)
		if alias == "" || m.opts.Models.Has(alias) {
			return nil
		}
		names := make([]string, 0, len(m.opts.Models.List()))
		for _, d := range m.opts.Models.List() {
			names = append(names, d.Name)
		}
		return fmt.Errorf("unknown model alias %q; available: %s", alias, strings.Join(names, ", "))
	}
}

func (m *Manager) emitWire(ev WireEvent) {
	if m.opts.OnEvent != nil {
		m.opts.OnEvent(ev)
	}
}

// ListWorkflows returns discovered project and global .dwf.js workflows.
// Project workflows take precedence over global ones with the same name.
func (m *Manager) ListWorkflows(workDir string) ([]WorkflowDescriptor, error) {
	wd, err := m.resolveWorkDir(workDir)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	var out []WorkflowDescriptor

	scanDir := func(dir, source string) error {
		if dir == "" {
			return nil
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("read workflows dir %q: %w", dir, err)
		}
		agentDirs := m.pluginAgentDirsFor(wd)
		availTools := m.availableTools()
		valModel := m.validateModelFn()
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".dwf.js") {
				continue
			}
			fullPath := filepath.Join(dir, e.Name())
			var (
				desc     WorkflowDescriptor
				cacheHit bool
				cacheKey descriptorCacheKey
				hasKey   bool
			)
			if info, ierr := e.Info(); ierr == nil {
				cacheKey = descriptorCacheKey{workDir: wd, path: fullPath, modNano: info.ModTime().UnixNano(), size: info.Size()}
				hasKey = true
				m.descMu.Lock()
				if cached, ok := m.descCache[cacheKey]; ok {
					desc = cached
					desc.Source = source
					cacheHit = true
				}
				m.descMu.Unlock()
			}
			if !cacheHit {
				raw, rerr := os.ReadFile(fullPath)
				stem := strings.TrimSuffix(e.Name(), ".dwf.js")
				desc = WorkflowDescriptor{
					Name:   stem,
					Path:   fullPath,
					Source: source,
				}
				if rerr != nil {
					desc.ValidationError = rerr.Error()
				} else {
					src := string(raw)
					rep, verr := workflow.ValidateSource(src, workflow.ValidateOptions{
						WorkDir:         wd,
						Filename:        e.Name(),
						ScriptPath:      fullPath,
						PluginAgentDirs: agentDirs,
						AvailableTools:  availTools,
						ValidateAgent:   agent.ValidateSubagentSpec,
						ValidateModel:   valModel,
					})
					desc.Header = rep.Header
					if name := strings.TrimSpace(rep.Header.Name); name != "" {
						desc.Name = name
					}
					desc.Description = strings.TrimSpace(rep.Header.Description)
					desc.Valid = verr == nil
					if verr != nil {
						desc.ValidationError = verr.Error()
					}
					if hasKey {
						m.descMu.Lock()
						if len(m.descCache) > 512 {
							clear(m.descCache)
						}
						m.descCache[cacheKey] = desc
						m.descMu.Unlock()
					}
				}
			}
			if _, dup := seen[desc.Name]; dup {
				continue
			}
			seen[desc.Name] = struct{}{}
			out = append(out, desc)
		}
		return nil
	}

	if err := scanDir(workflow.WorkflowDir(wd), "project"); err != nil {
		return nil, err
	}
	if err := scanDir(workflow.GlobalWorkflowDir(), "global"); err != nil {
		return nil, err
	}

	slices.SortFunc(out, func(a, b WorkflowDescriptor) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// GetScript resolves a workflow by name or path and returns its source and validation report.
func (m *Manager) GetScript(workDir, nameOrPath string) (*ScriptDetail, error) {
	wd, err := m.resolveWorkDir(workDir)
	if err != nil {
		return nil, err
	}
	wfPath, err := m.resolveWorkflowPath(wd, nameOrPath)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(wfPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrWorkflowNotFound, nameOrPath)
		}
		return nil, fmt.Errorf("read workflow %q: %w", wfPath, err)
	}
	src := string(raw)
	rep, verr := workflow.ValidateSource(src, workflow.ValidateOptions{
		WorkDir:         wd,
		Filename:        filepath.Base(wfPath),
		ScriptPath:      wfPath,
		PluginAgentDirs: m.pluginAgentDirsFor(wd),
		AvailableTools:  m.availableTools(),
		ValidateAgent:   agent.ValidateSubagentSpec,
		ValidateModel:   m.validateModelFn(),
	})
	stem := strings.TrimSuffix(filepath.Base(wfPath), ".dwf.js")
	detail := &ScriptDetail{
		WorkflowDescriptor: WorkflowDescriptor{
			Name:        cmp.Or(strings.TrimSpace(rep.Header.Name), stem),
			Path:        wfPath,
			Source:      workflowSource(wd, wfPath),
			Description: strings.TrimSpace(rep.Header.Description),
			Header:      rep.Header,
			Valid:       verr == nil,
		},
		SourceCode: src,
		Validation: rep,
	}
	if verr != nil {
		detail.ValidationError = verr.Error()
	}
	return detail, nil
}

// SaveScript validates and atomically writes a workflow script into
// <workDir>/.deepai/workflows/<sanitized>.dwf.js.
func (m *Manager) SaveScript(workDir, name, source string) (*ScriptDetail, error) {
	return m.SaveScriptInScope(workDir, "project", name, source)
}

// SaveScriptInScope validates and atomically writes a workflow script into either
// the project (<workDir>/.deepai/workflows/) or global (~/.deepai/workflows/) scope.
func (m *Manager) SaveScriptInScope(workDir, scope, name, source string) (*ScriptDetail, error) {
	normScope := strings.ToLower(strings.TrimSpace(scope))
	if normScope == "" {
		normScope = "project"
	}
	var wd, wfDir string
	switch normScope {
	case "project":
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return nil, err
		}
		wfDir = workflow.WorkflowDir(wd)
	case "global":
		if strings.TrimSpace(workDir) != "" || m.opts.DefaultWorkDir != "" {
			var err error
			wd, err = m.resolveWorkDir(workDir)
			if err != nil {
				return nil, err
			}
		}
		wfDir = workflow.GlobalWorkflowDir()
		if wfDir == "" {
			return nil, errors.New("global workflows directory cannot be determined")
		}
	default:
		return nil, fmt.Errorf("%w: invalid workflow scope %q (want project or global)", ErrInvalidPath, scope)
	}

	sanitized, err := sanitizeWorkflowName(name)
	if err != nil {
		return nil, err
	}
	target := filepath.Join(wfDir, sanitized+".dwf.js")
	if !isContainedPath(wfDir, target) {
		return nil, fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, name)
	}

	rep, verr := workflow.ValidateSource(source, workflow.ValidateOptions{
		WorkDir:             wd,
		Filename:            sanitized + ".dwf.js",
		ScriptPath:          target,
		Typecheck:           true,
		DisableWorkspaceTSC: true,
		PluginAgentDirs:     m.pluginAgentDirsFor(wd),
		AvailableTools:      m.availableTools(),
		ValidateAgent:       agent.ValidateSubagentSpec,
		ValidateModel:       m.validateModelFn(),
	})
	detail := &ScriptDetail{
		WorkflowDescriptor: WorkflowDescriptor{
			Name:        cmp.Or(strings.TrimSpace(rep.Header.Name), sanitized),
			Path:        target,
			Source:      normScope,
			Description: strings.TrimSpace(rep.Header.Description),
			Header:      rep.Header,
			Valid:       verr == nil,
		},
		SourceCode: source,
		Validation: rep,
	}
	if verr != nil {
		detail.ValidationError = verr.Error()
		return detail, verr
	}

	if err := os.MkdirAll(wfDir, 0o755); err != nil {
		return nil, fmt.Errorf("create workflows dir: %w", err)
	}
	realDir, err := filepath.EvalSymlinks(wfDir)
	if err != nil {
		return nil, fmt.Errorf("resolve workflows dir: %w", err)
	}
	if normScope == "project" {
		realWD, err := filepath.EvalSymlinks(wd)
		if err != nil {
			return nil, fmt.Errorf("resolve work_dir: %w", err)
		}
		if !isContainedPath(realWD, realDir) {
			return nil, fmt.Errorf("%w: workflows directory escapes work_dir", ErrInvalidPath)
		}
	}
	realTarget := filepath.Join(realDir, sanitized+".dwf.js")
	if !isStrictlyInside(realDir, realTarget) {
		return nil, fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, name)
	}
	if err := writeFileAtomic(realTarget, []byte(source)); err != nil {
		return nil, fmt.Errorf("save workflow %q: %w", sanitized, err)
	}
	return detail, nil
}

// PromoteToGlobal validates a project workflow and atomically copies (or moves)
// it into ~/.deepai/workflows/<sanitizedTarget>.dwf.js.
func (m *Manager) PromoteToGlobal(req PromoteRequest) (*ScriptDetail, error) {
	wd, err := m.resolveWorkDir(req.WorkDir)
	if err != nil {
		return nil, err
	}
	srcPath, err := m.resolveWorkflowPathInRoots(wd, req.Name, false)
	if err != nil {
		return nil, err
	}
	globalDir := workflow.GlobalWorkflowDir()
	if globalDir == "" {
		return nil, errors.New("global workflows directory cannot be determined")
	}
	targetName := cmp.Or(strings.TrimSpace(req.TargetName), strings.TrimSuffix(filepath.Base(srcPath), ".dwf.js"))
	sanitized, err := sanitizeWorkflowName(targetName)
	if err != nil {
		return nil, err
	}

	raw, err := os.ReadFile(srcPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrWorkflowNotFound, req.Name)
		}
		return nil, fmt.Errorf("read workflow %q: %w", srcPath, err)
	}
	source := string(raw)

	target := filepath.Join(globalDir, sanitized+".dwf.js")
	rep, verr := workflow.ValidateSource(source, workflow.ValidateOptions{
		WorkDir:             wd,
		Filename:            sanitized + ".dwf.js",
		ScriptPath:          target,
		Typecheck:           true,
		DisableWorkspaceTSC: true,
		PluginAgentDirs:     m.pluginAgentDirsFor(wd),
		AvailableTools:      m.availableTools(),
		ValidateAgent:       agent.ValidateSubagentSpec,
		ValidateModel:       m.validateModelFn(),
	})
	detail := &ScriptDetail{
		WorkflowDescriptor: WorkflowDescriptor{
			Name:        cmp.Or(strings.TrimSpace(rep.Header.Name), sanitized),
			Path:        target,
			Source:      "global",
			Description: strings.TrimSpace(rep.Header.Description),
			Header:      rep.Header,
			Valid:       verr == nil,
		},
		SourceCode: source,
		Validation: rep,
	}
	if verr != nil {
		detail.ValidationError = verr.Error()
		return detail, verr
	}

	if err := os.MkdirAll(globalDir, 0o755); err != nil {
		return nil, fmt.Errorf("create global workflows dir: %w", err)
	}
	realGlobalDir, err := filepath.EvalSymlinks(globalDir)
	if err != nil {
		return nil, fmt.Errorf("resolve global workflows dir: %w", err)
	}
	realTarget := filepath.Join(realGlobalDir, sanitized+".dwf.js")
	if !isStrictlyInside(realGlobalDir, realTarget) {
		return nil, fmt.Errorf("%w: %q escapes global workflows directory", ErrInvalidPath, targetName)
	}
	if !req.Overwrite {
		if _, statErr := os.Lstat(realTarget); statErr == nil {
			return nil, fmt.Errorf("%w: %s", ErrWorkflowExists, sanitized)
		}
	}
	if err := writeFileAtomic(realTarget, raw); err != nil {
		return nil, fmt.Errorf("promote workflow %q: %w", sanitized, err)
	}
	detail.Path = realTarget

	// Remove the project source only after the atomic global write succeeds.
	if req.Move {
		if err := os.Remove(srcPath); err != nil {
			return detail, fmt.Errorf("remove project workflow %q after promote: %w", srcPath, err)
		}
	}
	return detail, nil
}

// DeleteScript removes a workflow script confined strictly to either the
// project (<workDir>/.deepai/workflows/) or global (~/.deepai/workflows/) scope.
func (m *Manager) DeleteScript(workDir, scope, name string) error {
	normScope := strings.ToLower(strings.TrimSpace(scope))
	if normScope == "" {
		normScope = "project"
	}
	var wd, wfDir string
	switch normScope {
	case "project":
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return err
		}
		wfDir = workflow.WorkflowDir(wd)
	case "global":
		wfDir = workflow.GlobalWorkflowDir()
		if wfDir == "" {
			return errors.New("global workflows directory cannot be determined")
		}
	default:
		return fmt.Errorf("%w: invalid workflow scope %q (want project or global)", ErrInvalidPath, scope)
	}

	sanitized, err := sanitizeWorkflowName(name)
	if err != nil {
		return err
	}
	target := filepath.Join(wfDir, sanitized+".dwf.js")
	info, err := os.Lstat(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrWorkflowNotFound, sanitized)
		}
		return err
	}
	if info.IsDir() {
		return fmt.Errorf("%w: %q is a directory", ErrInvalidPath, name)
	}

	realDir, err := filepath.EvalSymlinks(wfDir)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if normScope == "project" {
		realWD, err := filepath.EvalSymlinks(wd)
		if err != nil {
			return fmt.Errorf("resolve work_dir: %w", err)
		}
		if !isContainedPath(realWD, realDir) {
			return fmt.Errorf("%w: workflows directory escapes work_dir", ErrInvalidPath)
		}
	}
	realTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if !isStrictlyInside(realDir, realTarget) {
		return fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, name)
	}
	if err := os.Remove(target); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrWorkflowNotFound, sanitized)
		}
		return fmt.Errorf("delete workflow %q: %w", sanitized, err)
	}
	return nil
}

// Validate statically validates either inline source or a stored workflow file.
func (m *Manager) Validate(workDir, nameOrPath, source string) (workflow.ValidationReport, error) {
	wd, err := m.resolveWorkDir(workDir)
	if err != nil {
		return workflow.ValidationReport{}, err
	}
	opts := workflow.ValidateOptions{
		WorkDir:             wd,
		Typecheck:           true,
		DisableWorkspaceTSC: true,
		PluginAgentDirs:     m.pluginAgentDirsFor(wd),
		AvailableTools:      m.availableTools(),
		ValidateAgent:       agent.ValidateSubagentSpec,
		ValidateModel:       m.validateModelFn(),
	}
	if strings.TrimSpace(source) != "" {
		opts.Filename = "workflow.dwf.js"
		if trimmed := strings.TrimSpace(nameOrPath); trimmed != "" {
			base := filepath.Base(trimmed)
			if !strings.HasSuffix(base, ".dwf.js") {
				base += ".dwf.js"
			}
			opts.Filename = base
		}
		return workflow.ValidateSource(source, opts)
	}
	wfPath, err := m.resolveWorkflowPath(wd, nameOrPath)
	if err != nil {
		return workflow.ValidationReport{}, err
	}
	return workflow.ValidateFile(wfPath, opts)
}

// Author runs the probe-driven workflowauthor.Author loop to create a new workflow.
func (m *Manager) Author(ctx context.Context, req AuthorRequest) (*AuthorResult, error) {
	wd, err := m.resolveWorkDir(req.WorkDir)
	if err != nil {
		return nil, err
	}
	if m.opts.Models == nil {
		return nil, errors.New("model registry is not configured")
	}
	if strings.TrimSpace(req.Goal) == "" {
		return nil, errors.New("workflow goal is required")
	}
	modelReg, err := modelRegistryWithOverride(m.opts.Models, req.Model)
	if err != nil {
		return nil, err
	}
	ctxWindow, effort, temp := m.effectiveModelParams(modelReg)
	// Without this the nested authoring agent is a black box for minutes.
	var lastProgress time.Time
	authorOnEvent := func(ev agent.AgentEvent) {
		if m.opts.OnEvent == nil {
			return
		}
		switch ev.Type {
		case agent.AgentEventToolCallStart, agent.AgentEventToolCallEnd:
		case agent.AgentEventProgress:
			if time.Since(lastProgress) < heartbeatThrottle {
				return
			}
			lastProgress = time.Now()
		default:
			return
		}
		m.emitWire(WireEvent{Kind: EventAuthorEvent, WorkDir: wd, Payload: ev})
	}
	agentDirs := m.pluginAgentDirsFor(wd)
	availTools := m.availableTools()
	res, err := workflowauthor.Author(ctx, workflowauthor.AuthorConfig{
		WorkDir:         wd,
		ModelRegistry:   modelReg,
		ModelAlias:      modelReg.DefaultName(),
		ContextWindow:   ctxWindow,
		ReasoningEffort: effort,
		Temperature:     temp,
		PluginAgentDirs: agentDirs,
		AvailableTools:  availTools,
		OutputPath:      req.OutputPath,
		Goal:            req.Goal,
		OnEvent:         authorOnEvent,
	})
	if err != nil {
		return nil, err
	}
	out := &AuthorResult{
		OutputPath: res.OutputPath,
		Response:   res.Response,
	}
	if res.OutputPath != "" {
		rep, verr := workflow.ValidateFile(res.OutputPath, workflow.ValidateOptions{
			Ctx:                 ctx,
			WorkDir:             wd,
			Typecheck:           true,
			DisableWorkspaceTSC: true,
			PluginAgentDirs:     agentDirs,
			AvailableTools:      availTools,
			ValidateAgent:       agent.ValidateSubagentSpec,
			ValidateModel:       m.validateModelFn(),
		})
		if verr == nil || len(rep.Errors) > 0 {
			out.Validation = &rep
		}
	}
	return out, nil
}

// StartRun validates the workflow script and args upfront, launches the runner
// in a background goroutine, and returns the initial live RunView.
func (m *Manager) StartRun(ctx context.Context, req RunRequest) (*RunView, error) {
	wd, err := m.resolveWorkDir(req.WorkDir)
	if err != nil {
		return nil, err
	}
	wfPath, err := m.resolveWorkflowPath(wd, req.Name)
	if err != nil {
		return nil, err
	}
	scriptBytes, err := os.ReadFile(wfPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrWorkflowNotFound, req.Name)
		}
		return nil, fmt.Errorf("read workflow %q: %w", wfPath, err)
	}
	script := string(scriptBytes)

	// Fail fast on header or arg errors before creating a goroutine or run dir.
	header, err := workflow.ParseHeader(script)
	if err != nil {
		return nil, err
	}
	if _, err := workflow.ResolveArgs(header, req.Args, req.DryRun); err != nil {
		return nil, err
	}

	execRes, err := m.newExecutorFn(wd, req.Model)
	if err != nil {
		return nil, err
	}

	concurrency := req.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}
	var timeout time.Duration
	if req.TimeoutSeconds > 0 {
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}
	stem := strings.TrimSuffix(filepath.Base(wfPath), ".dwf.js")
	wfName := cmp.Or(strings.TrimSpace(header.Name), stem)
	trigger := cmp.Or(strings.TrimSpace(req.TriggerSource), "api")

	hasCustomReq := len(req.Args) > 0 || req.DryRun || req.Concurrency > 0 || req.MaxTokensBudget > 0 || req.TimeoutSeconds > 0 || strings.TrimSpace(req.Model) != ""
	runCtx, runCancel := context.WithCancel(m.baseCtx)
	disableFindings := req.DisableFindings || findings.DisableFindingsFromContext(ctx)
	rec := &liveRun{
		view: RunView{
			Name:            wfName,
			WorkDir:         wd,
			Outcome:         workflow.OutcomeRunning,
			TriggerSource:   trigger,
			DisableFindings: disableFindings,
			StartedAt:       time.Now().UTC(),
			Live:            true,
			Request:         &RunRequest{Args: maps.Clone(req.Args), DryRun: req.DryRun, Concurrency: concurrency, MaxTokensBudget: req.MaxTokensBudget, TimeoutSeconds: req.TimeoutSeconds, Model: req.Model},
		},
		cancel:          runCancel,
		done:            make(chan struct{}),
		lastSubProgress: make(map[string]time.Time),
	}

	runsDir := workflow.DefaultRunsDir(wd)
	createdCh := make(chan workflow.RunSummary, 1)
	var runIDAtom atomic.Value

	runner := workflow.NewRunner(workflow.RunnerConfig{
		WorkDir:             wd,
		RunsDir:             runsDir,
		Executor:            execRes.executor,
		MaxAgentConcurrency: concurrency,
		MaxTokensBudget:     req.MaxTokensBudget,
		Timeout:             timeout,
		PluginAgentDirs:     m.pluginAgentDirsFor(wd),
		AvailableTools:      m.availableTools(),
		ValidateAgent:       agent.ValidateSubagentSpec,
		OnRunCreated: func(sum workflow.RunSummary) {
			runIDAtom.Store(sum.RunID)
			select {
			case createdCh <- sum:
			default:
			}
		},
		OnEvent: func(ev workflow.Event) {
			m.handleLiveEvent(rec, ev)
		},
		OnSubagentEvent: func(ev subagent.TaskEvent) {
			m.handleLiveSubagentEvent(rec, ev)
		},
		OnFinding: func(fctx context.Context, item workflow.FindingInput) (string, error) {
			if m.opts.RecordFinding == nil {
				return "", nil
			}
			rid, _ := runIDAtom.Load().(string)
			return m.opts.RecordFinding(fctx, wd, rid, wfName, disableFindings, item)
		},
	})

	type runOutcome struct {
		res workflow.RunResult
		err error
	}
	startupDone := make(chan runOutcome, 1)
	var reportedStarted sync.Once
	report := func(out runOutcome) {
		reportedStarted.Do(func() { startupDone <- out })
	}

	m.wg.Go(func() {
		defer func() {
			runCancel()
			if execRes.cleanup != nil {
				execRes.cleanup()
			}
		}()

		res, runErr := runner.Run(runCtx, workflow.RunOptions{
			Name:     wfName,
			Filename: filepath.Base(wfPath),
			Script:   script,
			RawArgs:  req.Args,
			DryRun:   req.DryRun,
		})
		report(runOutcome{res: res, err: runErr})
		m.finishLiveRun(rec, res, runErr)
	})

	startupTimer := time.NewTimer(runStartupTimeout)
	defer startupTimer.Stop()
	var (
		runID   string
		shortID string
		outDir  string
	)
	select {
	case sum := <-createdCh:
		runID = sum.RunID
		shortID = sum.ShortID
		outDir = sum.OutDir
	case fastOut := <-startupDone:
		if fastOut.res.Summary.RunID == "" {
			runCancel()
			if fastOut.err != nil {
				return nil, fastOut.err
			}
			return nil, errors.New("workflow runner exited without creating a run directory")
		}
		runID = fastOut.res.Summary.RunID
		shortID = fastOut.res.Summary.ShortID
		outDir = fastOut.res.Summary.OutDir
	case <-ctx.Done():
		runCancel()
		return nil, ctx.Err()
	case <-startupTimer.C:
		runCancel()
		return nil, errors.New("timed out waiting for workflow run initialization")
	}

	m.mu.Lock()
	rec.view.RunID = runID
	rec.view.ShortID = shortID
	rec.view.OutDir = outDir
	normalizeRunArtifacts(&rec.view)
	rec.registered = true
	m.runs[runID] = rec
	alreadyFinished := !rec.view.Live
	if alreadyFinished {
		m.trackFinishedLocked(runID)
	}
	startedView := cloneRunView(rec.view)
	pending := slices.Clone(rec.pendingEvents)
	rec.pendingEvents = nil
	var finishedView *RunView
	if alreadyFinished {
		fv := cloneRunView(rec.view)
		finishedView = &fv
	}
	m.mu.Unlock()

	// Only persist request.json when non-default inputs were supplied so routine runs do not write extra sidecars.
	if hasCustomReq && outDir != "" {
		if raw, jerr := json.MarshalIndent(startedView.Request, "", "  "); jerr == nil {
			if werr := writeFileAtomic(filepath.Join(outDir, runRequestFile), raw); werr != nil {
				m.log.Warn("persist run request failed", "run_id", runID, "err", werr)
			}
		}
	}

	m.emitWire(WireEvent{
		Kind:    EventRunStarted,
		RunID:   startedView.RunID,
		WorkDir: startedView.WorkDir,
		Payload: startedView,
	})
	for _, ev := range pending {
		m.emitWire(WireEvent{
			Kind:    EventRunEvent,
			RunID:   startedView.RunID,
			WorkDir: startedView.WorkDir,
			Payload: ev,
		})
	}
	if finishedView != nil {
		m.emitWire(WireEvent{
			Kind:    EventRunFinished,
			RunID:   finishedView.RunID,
			WorkDir: finishedView.WorkDir,
			Payload: *finishedView,
		})
	}
	return &startedView, nil
}

func (m *Manager) handleLiveEvent(rec *liveRun, ev workflow.Event) {
	now := time.Now().UTC()
	var wire *WireEvent

	m.mu.Lock()
	if !rec.view.Live {
		m.mu.Unlock()
		return
	}
	rec.events = append(rec.events, ev)
	rec.view.EventCount = len(rec.events)
	applyEventToView(&rec.view, ev)

	shouldForward := true
	if ev.Type == "world_run_heartbeat" || ev.Type == "agent_heartbeat" {
		if !rec.lastHeartbeat.IsZero() && now.Sub(rec.lastHeartbeat) < heartbeatThrottle {
			shouldForward = false
		} else {
			rec.lastHeartbeat = now
		}
	}
	if shouldForward {
		if rec.registered {
			wire = &WireEvent{
				Kind:    EventRunEvent,
				RunID:   rec.view.RunID,
				WorkDir: rec.view.WorkDir,
				Payload: ev,
			}
		} else {
			rec.pendingEvents = append(rec.pendingEvents, ev)
		}
	}
	m.mu.Unlock()

	if wire != nil {
		m.emitWire(*wire)
	}
}

func (m *Manager) handleLiveSubagentEvent(rec *liveRun, ev subagent.TaskEvent) {
	if m.opts.OnEvent == nil {
		return
	}
	if ev.ToolName == "" && ev.Phase == "" && ev.Message == "" {
		return
	}
	now := time.Now().UTC()
	m.mu.Lock()
	if !rec.view.Live || !rec.registered {
		m.mu.Unlock()
		return
	}
	key := cmp.Or(ev.TaskID, "_default")
	if ev.ToolStatus != "ok" && ev.ToolStatus != "error" {
		if last, ok := rec.lastSubProgress[key]; ok && now.Sub(last) < subagentProgressThrottle {
			m.mu.Unlock()
			return
		}
	}
	rec.lastSubProgress[key] = now
	runID := rec.view.RunID
	workDir := rec.view.WorkDir
	phase := rec.view.Phase
	m.mu.Unlock()

	msg := ev.Message
	if ev.ToolName != "" {
		msg = ev.ToolName
		if ev.ToolStatus != "" {
			msg += " (" + ev.ToolStatus + ")"
		}
	} else if msg == "" && ev.Phase != "" {
		msg = ev.Phase
	}
	wfEv := workflow.Event{
		Timestamp: now,
		Type:      "agent_progress",
		Phase:     phase,
		Message:   msg,
		Data: map[string]any{
			"task_id":     ev.TaskID,
			"description": ev.Description,
			"phase":       ev.Phase,
			"tool_name":   ev.ToolName,
			"tool_args":   ev.ToolArgs,
			"tool_status": ev.ToolStatus,
		},
	}
	m.emitWire(WireEvent{
		Kind:    EventRunEvent,
		RunID:   runID,
		WorkDir: workDir,
		Payload: wfEv,
	})
}

func (m *Manager) finishLiveRun(rec *liveRun, res workflow.RunResult, runErr error) {
	var wire *WireEvent

	m.mu.Lock()
	if res.Summary.RunID != "" {
		rec.view.RunID = res.Summary.RunID
		rec.view.ShortID = res.Summary.ShortID
		rec.view.OutDir = res.Summary.OutDir
		rec.view.Name = cmp.Or(res.Summary.Name, rec.view.Name)
		rec.view.Outcome = res.Summary.Outcome
		rec.view.Error = res.Summary.Error
		rec.view.Phase = cmp.Or(res.Summary.Phase, rec.view.Phase)
		if !res.Summary.StartedAt.IsZero() {
			rec.view.StartedAt = res.Summary.StartedAt
		}
		rec.view.FinishedAt = res.Summary.FinishedAt
		rec.view.DurationMS = res.Summary.DurationMS
		rec.view.PromptTokens = res.Summary.PromptTokens
		rec.view.CompletionTokens = res.Summary.CompletionTokens
		rec.view.TotalTokens = res.Summary.TotalTokens
		rec.view.AgentCalls = res.Summary.AgentCalls
		rec.view.WorldCalls = res.Summary.WorldCalls
		rec.view.FindingsRecorded = res.Summary.FindingsRecorded
		rec.view.PrimaryArtifact = res.Summary.PrimaryArtifact
		rec.view.Artifacts = slices.Clone(res.Summary.Artifacts)
		normalizeRunArtifacts(&rec.view)
	} else {
		rec.view.Outcome = workflow.OutcomeError
		rec.view.FinishedAt = time.Now().UTC()
		rec.view.DurationMS = rec.view.FinishedAt.Sub(rec.view.StartedAt).Milliseconds()
		if runErr != nil {
			rec.view.Error = runErr.Error()
		}
	}
	rec.view.Live = false
	close(rec.done)

	if rec.registered {
		m.trackFinishedLocked(rec.view.RunID)
		finView := cloneRunView(rec.view)
		wire = &WireEvent{
			Kind:    EventRunFinished,
			RunID:   finView.RunID,
			WorkDir: finView.WorkDir,
			Payload: finView,
		}
	}
	m.mu.Unlock()

	if wire != nil {
		m.emitWire(*wire)
	}
}

func (m *Manager) trackFinishedLocked(runID string) {
	if runID == "" || slices.Contains(m.finishedOrder, runID) {
		return
	}
	m.finishedOrder = append(m.finishedOrder, runID)
	for len(m.finishedOrder) > maxRetainedFinishedRuns {
		oldest := m.finishedOrder[0]
		m.finishedOrder = m.finishedOrder[1:]
		if r := m.runs[oldest]; r != nil && !r.view.Live {
			delete(m.runs, oldest)
		}
	}
}

// WaitRun blocks until the specified live run finishes or ctx is canceled.
func (m *Manager) WaitRun(ctx context.Context, runID string) (*RunView, error) {
	if err := validateRunID(runID); err != nil {
		return nil, err
	}
	m.mu.Lock()
	rec := m.runs[runID]
	if rec == nil {
		m.mu.Unlock()
		return m.GetRun(runID, "")
	}
	done := rec.done
	m.mu.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if cur := m.runs[runID]; cur != nil {
		v := cloneRunView(cur.view)
		return &v, nil
	}
	return nil, ErrRunNotFound
}

// CancelRun cancels a live workflow run across workspaces.
func (m *Manager) CancelRun(runID string) error {
	return m.CancelRunInWorkDir(runID, "")
}

// CancelRunInWorkDir cancels a live workflow run, restricting lookup to workDir when non-empty.
func (m *Manager) CancelRunInWorkDir(runID, workDir string) error {
	if err := validateRunID(runID); err != nil {
		return err
	}
	explicitWD := strings.TrimSpace(workDir) != ""
	var wd string
	if explicitWD {
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return err
		}
	}
	m.mu.Lock()
	rec := m.runs[runID]
	if rec == nil || (explicitWD && rec.view.WorkDir != wd) {
		m.mu.Unlock()
		return ErrRunNotFound
	}
	if !rec.view.Live {
		m.mu.Unlock()
		return fmt.Errorf("workflow run %q is already finished (%s)", runID, rec.view.Outcome)
	}
	cancelFn := rec.cancel
	m.mu.Unlock()
	cancelFn()
	return nil
}

// ListRuns merges live in-memory runs and historical runs on disk, sorted newest-first.
func (m *Manager) ListRuns(workDir string, limit int) ([]RunView, error) {
	wd, err := m.resolveWorkDir(workDir)
	if err != nil {
		return nil, err
	}

	byID := make(map[string]RunView)
	liveIDs := make(map[string]bool)

	m.mu.Lock()
	for id, r := range m.runs {
		if r.view.WorkDir == wd {
			byID[id] = cloneRunView(r.view)
			liveIDs[id] = r.view.Live
		}
	}
	m.mu.Unlock()

	runsDir := workflow.DefaultRunsDir(wd)
	entries, err := os.ReadDir(runsDir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read workflow runs dir %q: %w", runsDir, err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		id := e.Name()
		if liveIDs[id] {
			continue
		}
		if existing, ok := byID[id]; ok {
			if existing.EventCount == 0 {
				if cnt := countFileLines(filepath.Join(runsDir, id, "events.jsonl")); cnt > 0 {
					existing.EventCount = cnt
					byID[id] = existing
				}
			}
			continue
		}
		runDir := filepath.Join(runsDir, id)
		v, ok := loadHistoricalRun(runDir, id, wd)
		if !ok {
			continue
		}
		byID[id] = v
	}

	out := make([]RunView, 0, len(byID))
	for _, v := range byID {
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b RunView) int {
		if c := b.StartedAt.Compare(a.StartedAt); c != 0 {
			return c
		}
		return cmp.Compare(b.RunID, a.RunID)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// GetRun returns a live or historical RunView by runID.
func (m *Manager) GetRun(runID, workDir string) (*RunView, error) {
	if err := validateRunID(runID); err != nil {
		return nil, err
	}
	explicitWD := strings.TrimSpace(workDir) != ""
	var wd string
	if explicitWD || m.opts.DefaultWorkDir != "" {
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return nil, err
		}
	}

	m.mu.Lock()
	if rec := m.runs[runID]; rec != nil {
		if !explicitWD || rec.view.WorkDir == wd {
			v := cloneRunView(rec.view)
			m.mu.Unlock()
			return &v, nil
		}
	}
	m.mu.Unlock()

	if wd == "" {
		return nil, ErrRunNotFound
	}
	runDir := filepath.Join(workflow.DefaultRunsDir(wd), runID)
	v, ok := loadHistoricalRun(runDir, runID, wd)
	if !ok {
		return nil, ErrRunNotFound
	}
	return &v, nil
}

// DeleteRun removes a finished workflow run directory, its artifacts, and any
// in-memory entry. Active runs return ErrRunActive and must be cancelled first.
func (m *Manager) DeleteRun(runID, workDir string) error {
	if err := validateRunID(runID); err != nil {
		return err
	}
	explicitWD := strings.TrimSpace(workDir) != ""
	var wd string
	if explicitWD || m.opts.DefaultWorkDir != "" {
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return err
		}
	}

	var (
		outDir     string
		runWD      string
		foundInMem bool
	)
	m.mu.Lock()
	if rec := m.runs[runID]; rec != nil && (!explicitWD || rec.view.WorkDir == wd) {
		if rec.view.Live || rec.view.Outcome == workflow.OutcomeRunning {
			m.mu.Unlock()
			return ErrRunActive
		}
		outDir = rec.view.OutDir
		runWD = rec.view.WorkDir
		foundInMem = true
	}
	m.mu.Unlock()

	if !foundInMem {
		if wd == "" {
			return ErrRunNotFound
		}
		runWD = wd
		outDir = filepath.Join(workflow.DefaultRunsDir(wd), runID)
		info, err := os.Stat(outDir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return ErrRunNotFound
			}
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", ErrInvalidPath, runID)
		}
		if isRunLockAlive(outDir) {
			return ErrRunActive
		}
	}

	if outDir != "" {
		if _, err := os.Stat(outDir); err == nil {
			runsDir := workflow.DefaultRunsDir(runWD)
			realRunsDir, err := filepath.EvalSymlinks(runsDir)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidPath, err)
			}
			realOutDir, err := filepath.EvalSymlinks(outDir)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidPath, err)
			}
			if realOutDir == realRunsDir || !isStrictlyInside(realRunsDir, realOutDir) {
				return fmt.Errorf("%w: %q escapes runs directory", ErrInvalidPath, runID)
			}
			if err := os.RemoveAll(realOutDir); err != nil {
				return fmt.Errorf("delete workflow run %q: %w", runID, err)
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}

	m.mu.Lock()
	delete(m.runs, runID)
	m.finishedOrder = slices.DeleteFunc(m.finishedOrder, func(id string) bool { return id == runID })
	m.mu.Unlock()
	return nil
}

// GetRunEvents returns events starting at index since (up to limit when limit > 0)
// along with the total event count.
func (m *Manager) GetRunEvents(runID, workDir string, since, limit int) ([]workflow.Event, int, error) {
	if err := validateRunID(runID); err != nil {
		return nil, 0, err
	}
	if since < 0 {
		since = 0
	}

	explicitWD := strings.TrimSpace(workDir) != ""
	var wd string
	if explicitWD || m.opts.DefaultWorkDir != "" {
		var err error
		wd, err = m.resolveWorkDir(workDir)
		if err != nil {
			return nil, 0, err
		}
	}

	m.mu.Lock()
	if rec := m.runs[runID]; rec != nil && (!explicitWD || rec.view.WorkDir == wd) {
		total := len(rec.events)
		if since >= total {
			m.mu.Unlock()
			return []workflow.Event{}, total, nil
		}
		end := total
		if limit > 0 && since+limit < end {
			end = since + limit
		}
		out := slices.Clone(rec.events[since:end])
		m.mu.Unlock()
		return out, total, nil
	}
	m.mu.Unlock()

	if wd == "" {
		return nil, 0, ErrRunNotFound
	}
	runDir := filepath.Join(workflow.DefaultRunsDir(wd), runID)
	eventsPath := filepath.Join(runDir, "events.jsonl")
	events, err := readEventsFile(eventsPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, serr := os.Stat(runDir); serr == nil {
				return []workflow.Event{}, 0, nil
			}
			return nil, 0, ErrRunNotFound
		}
		return nil, 0, fmt.Errorf("read workflow events %q: %w", eventsPath, err)
	}
	total := len(events)
	if since >= total {
		return []workflow.Event{}, total, nil
	}
	end := total
	if limit > 0 && since+limit < end {
		end = since + limit
	}
	return events[since:end], total, nil
}

// ReadArtifact safely reads a file confined strictly inside run.OutDir and
// returns its bytes and detected Content-Type.
func (m *Manager) ReadArtifact(runID, workDir, relPath string) ([]byte, string, error) {
	if strings.TrimSpace(relPath) == "" || strings.ContainsRune(relPath, 0) {
		return nil, "", fmt.Errorf("%w: artifact path is empty or invalid", ErrInvalidPath)
	}
	if filepath.IsAbs(relPath) {
		return nil, "", fmt.Errorf("%w: artifact path must be relative", ErrInvalidPath)
	}
	if slices.Contains(strings.Split(filepath.ToSlash(relPath), "/"), "..") {
		return nil, "", fmt.Errorf("%w: path traversal is not allowed", ErrInvalidPath)
	}

	view, err := m.GetRun(runID, workDir)
	if err != nil {
		return nil, "", err
	}
	if view.OutDir == "" {
		return nil, "", ErrRunNotFound
	}
	runsWD := view.WorkDir
	if runsWD == "" {
		runsWD, err = m.resolveWorkDir(workDir)
		if err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
		}
	}
	realRunsDir, err := filepath.EvalSymlinks(workflow.DefaultRunsDir(runsWD))
	if err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	realOutDir, err := filepath.EvalSymlinks(view.OutDir)
	if err != nil {
		return nil, "", fmt.Errorf("resolve run output dir: %w", err)
	}
	if realOutDir == realRunsDir || !isStrictlyInside(realRunsDir, realOutDir) {
		return nil, "", fmt.Errorf("%w: run output directory escapes runs directory", ErrInvalidPath)
	}
	candidate := filepath.Join(realOutDir, filepath.Clean(relPath))
	realTarget, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, "", err
		}
		return nil, "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if !isStrictlyInside(realOutDir, realTarget) {
		return nil, "", fmt.Errorf("%w: %q escapes run output directory", ErrInvalidPath, relPath)
	}
	info, err := os.Stat(realTarget)
	if err != nil {
		return nil, "", err
	}
	if info.IsDir() {
		return nil, "", fmt.Errorf("%w: %q is a directory", ErrInvalidPath, relPath)
	}
	data, err := os.ReadFile(realTarget)
	if err != nil {
		return nil, "", err
	}
	return data, detectContentType(realTarget, data), nil
}

// Clean removes expired workflow run artifacts and finished managed worktrees.
func (m *Manager) Clean(ctx context.Context, workDir string, opts workflow.CleanOptions) (workflow.CleanResult, error) {
	wd, err := m.resolveWorkDir(workDir)
	if err != nil {
		return workflow.CleanResult{}, err
	}
	return workflow.Clean(ctx, wd, opts)
}

func (m *Manager) resolveWorkflowPath(workDir, nameOrPath string) (string, error) {
	return m.resolveWorkflowPathInRoots(workDir, nameOrPath, true)
}

func (m *Manager) resolveWorkflowPathInRoots(workDir, nameOrPath string, includeGlobal bool) (string, error) {
	trimmed := strings.TrimSpace(nameOrPath)
	if trimmed == "" {
		return "", fmt.Errorf("%w: name or path is required", ErrWorkflowNotFound)
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", fmt.Errorf("%w: invalid workflow path %q", ErrInvalidPath, nameOrPath)
	}
	if slices.Contains(strings.Split(filepath.ToSlash(trimmed), "/"), "..") {
		return "", fmt.Errorf("%w: path traversal is not allowed in %q", ErrInvalidPath, nameOrPath)
	}

	projectDir := workflow.WorkflowDir(workDir)
	globalDir := ""
	if includeGlobal {
		globalDir = workflow.GlobalWorkflowDir()
	}
	allowedRoots := make([]string, 0, 4)
	for _, d := range []string{projectDir, globalDir} {
		if d == "" {
			continue
		}
		if real, err := filepath.EvalSymlinks(d); err == nil {
			allowedRoots = append(allowedRoots, real)
		}
		allowedRoots = append(allowedRoots, filepath.Clean(d))
	}

	isAllowed := func(candidate string) (string, bool, error) {
		if !strings.HasSuffix(candidate, ".dwf.js") {
			return "", false, fmt.Errorf("%w: workflow path %q must end with .dwf.js", ErrInvalidPath, nameOrPath)
		}
		info, err := os.Stat(candidate)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return "", false, nil
			}
			return "", false, err
		}
		if info.IsDir() {
			return "", false, fmt.Errorf("%w: %q is a directory", ErrInvalidPath, nameOrPath)
		}
		realTarget, err := filepath.EvalSymlinks(candidate)
		if err != nil {
			return "", false, fmt.Errorf("%w: %v", ErrInvalidPath, err)
		}
		if !strings.HasSuffix(realTarget, ".dwf.js") {
			return "", false, fmt.Errorf("%w: resolved workflow path %q must end with .dwf.js", ErrInvalidPath, nameOrPath)
		}
		for _, root := range allowedRoots {
			if isStrictlyInside(root, realTarget) {
				return realTarget, true, nil
			}
		}
		return "", false, fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, nameOrPath)
	}

	if filepath.IsAbs(trimmed) {
		resolved, ok, err := isAllowed(trimmed)
		if err != nil {
			return "", err
		}
		if !ok {
			// Reject absolute paths outside allowed workflow directories as ErrInvalidPath.
			if !strings.HasSuffix(trimmed, ".dwf.js") {
				return "", fmt.Errorf("%w: %q", ErrInvalidPath, nameOrPath)
			}
			inRoot := false
			for _, root := range allowedRoots {
				if isStrictlyInside(root, filepath.Clean(trimmed)) {
					inRoot = true
					break
				}
			}
			if !inRoot {
				return "", fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, nameOrPath)
			}
			return "", fmt.Errorf("%w: %s", ErrWorkflowNotFound, trimmed)
		}
		return resolved, nil
	}

	var candidates []string
	// Allow repo-relative ".deepai/workflows/<name>.dwf.js" as well as bare names.
	relClean := filepath.Clean(trimmed)
	if isStrictlyInside(projectDir, filepath.Join(workDir, relClean)) {
		candidates = append(candidates, filepath.Join(workDir, relClean))
	}
	candidates = append(candidates, filepath.Join(projectDir, relClean))
	if !strings.HasSuffix(relClean, ".dwf.js") {
		candidates = append(candidates, filepath.Join(projectDir, relClean+".dwf.js"))
	}
	if globalDir != "" {
		candidates = append(candidates, filepath.Join(globalDir, relClean))
		if !strings.HasSuffix(relClean, ".dwf.js") {
			candidates = append(candidates, filepath.Join(globalDir, relClean+".dwf.js"))
		}
	}

	for _, c := range candidates {
		if !strings.HasSuffix(c, ".dwf.js") {
			if _, statErr := os.Stat(c); statErr == nil {
				return "", fmt.Errorf("%w: workflow path %q must end with .dwf.js", ErrInvalidPath, nameOrPath)
			}
			continue
		}
		resolved, ok, err := isAllowed(c)
		if err != nil {
			return "", err
		}
		if ok {
			return resolved, nil
		}
	}
	// Fallback: when a bare workflow name was passed, match against header.name so
	// scripts saved under a different filename stem still resolve consistently with ListWorkflows.
	if !strings.ContainsAny(trimmed, `/\`) {
		wantName := strings.TrimSuffix(trimmed, ".dwf.js")
		for _, dir := range []string{projectDir, globalDir} {
			if dir == "" {
				continue
			}
			entries, rerr := os.ReadDir(dir)
			if rerr != nil {
				continue
			}
			for _, e := range entries {
				if e.IsDir() || !strings.HasSuffix(e.Name(), ".dwf.js") {
					continue
				}
				full := filepath.Join(dir, e.Name())
				raw, ferr := os.ReadFile(full)
				if ferr != nil {
					continue
				}
				if hdr, herr := workflow.ParseHeader(string(raw)); herr == nil && strings.TrimSpace(hdr.Name) == wantName {
					if resolved, ok, aerr := isAllowed(full); aerr == nil && ok {
						return resolved, nil
					}
				}
			}
		}
	}
	// If caller passed a relative path with separators that didn't resolve inside allowed dirs, reject it.
	if strings.ContainsAny(trimmed, `/\`) && !isStrictlyInside(projectDir, filepath.Join(workDir, relClean)) {
		return "", fmt.Errorf("%w: %q escapes workflows directory", ErrInvalidPath, nameOrPath)
	}
	return "", fmt.Errorf("%w: %s", ErrWorkflowNotFound, trimmed)
}

func (m *Manager) buildExecutor(workDir, modelOverride string) (executorBuildResult, error) {
	if m.opts.Models == nil {
		return executorBuildResult{}, errors.New("model registry is not configured")
	}
	modelReg, err := modelRegistryWithOverride(m.opts.Models, modelOverride)
	if err != nil {
		return executorBuildResult{}, err
	}
	ctxWindow, effort, temp := m.effectiveModelParams(modelReg)

	var sb *sandbox.Sandbox
	if sbBase := strings.TrimSpace(m.opts.SandboxBaseDir); sbBase != "" {
		sb, err = sandbox.NewSession(sbBase, sandbox.Config{})
		if err != nil {
			return executorBuildResult{}, fmt.Errorf("workflow sandbox init: %w", err)
		}
	}

	agentDirs, skillRoots := m.pluginDirsFor(workDir)
	skillReg := skill.NewRegistry()
	_ = skillReg.LoadAllReported(workDir, skillRoots)

	var instructions string
	for _, p := range []string{config.GlobalInstructions(), config.ProjectInstructions(workDir)} {
		if p == "" {
			continue
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			continue
		}
		if content := strings.TrimSpace(string(data)); content != "" {
			if instructions != "" {
				instructions += "\n\n"
			}
			instructions += content
		}
	}

	toolReg := m.workflowToolRegistry(skillReg)

	exec := agent.NewSubagentExecutor(modelReg, toolReg, sb).
		WithWorkDir(workDir).
		WithPluginAgentDirs(agentDirs).
		WithSkillRegistry(skillReg).
		WithInstructions(instructions).
		WithContextWindow(ctxWindow).
		WithMaxTokens(new(agent.ResolveMaxOutputTokens())).
		WithReasoningEffort(effort).
		WithTemperature(temp)

	var cleanup func()
	if sb != nil {
		cleanup = func() { _ = sb.Close() }
	}
	return executorBuildResult{executor: exec, cleanup: cleanup}, nil
}

func (m *Manager) effectiveModelParams(reg *llm.ModelRegistry) (contextWindow int, effort string, temp *float64) {
	contextWindow = m.opts.ContextWindow
	if contextWindow <= 0 {
		contextWindow = 192000
	}
	effort = strings.TrimSpace(m.opts.ReasoningEffort)
	temp = m.opts.Temperature
	if reg != nil {
		if def, ok := reg.Resolve(reg.DefaultName()); ok {
			if def.ContextWindow > 0 {
				contextWindow = def.ContextWindow
			}
			if strings.TrimSpace(def.Effort) != "" {
				effort = strings.TrimSpace(def.Effort)
			}
			if def.Temperature != nil {
				temp = def.Temperature
			}
		}
	}
	return contextWindow, effort, temp
}

func modelRegistryWithOverride(base *llm.ModelRegistry, override string) (*llm.ModelRegistry, error) {
	override = strings.TrimSpace(override)
	if override == "" || override == base.DefaultName() {
		return base, nil
	}
	defs := base.List()
	if base.Has(override) {
		return llm.NewModelRegistry(defs, override)
	}
	var (
		provider      string
		baseURL       string
		effort        string
		contextWindow int
	)
	if def, ok := base.Resolve(base.DefaultName()); ok {
		provider = def.Provider
		baseURL = def.BaseURL
		contextWindow = def.ContextWindow
		effort = def.Effort
	}
	defaultProvider := provider
	modelName := override
	if p, m, ok := strings.Cut(override, "/"); ok {
		pl := strings.ToLower(strings.TrimSpace(p))
		switch pl {
		case "openai", "anthropic", "qwen", "gemini", "groq", "ollama", "glm", "bedrock", "deepseek", "openai-compat":
			provider = pl
			modelName = strings.TrimSpace(m)
		}
	}
	newDef := llm.ModelDef{
		Name:     override,
		Provider: provider,
		Model:    modelName,
	}
	if strings.EqualFold(provider, defaultProvider) {
		newDef.BaseURL = baseURL
		newDef.ContextWindow = contextWindow
		newDef.Effort = effort
	}
	defs = append(slices.Clone(defs), newDef)
	return llm.NewModelRegistry(defs, override)
}

func applyEventToView(v *RunView, ev workflow.Event) {
	switch ev.Type {
	case "phase":
		if p := cmp.Or(ev.Phase, ev.Message); p != "" {
			v.Phase = p
		}
	case "agent_start":
		v.AgentCalls++
	case "agent_end":
		if tok, ok := asInt64(ev.Data["total_tokens"]); ok && tok > 0 {
			v.TotalTokens += tok
		}
	case "world_run":
		v.WorldCalls++
	case "findings_reported":
		if n, ok := asInt64(ev.Data["recorded"]); ok && n > 0 {
			v.FindingsRecorded += n
		}
	case "artifact":
		id, _ := ev.Data["id"].(string)
		kind, _ := ev.Data["kind"].(string)
		path, _ := ev.Data["path"].(string)
		title, _ := ev.Data["title"].(string)
		primary, _ := ev.Data["primary"].(bool)
		rec := workflow.ArtifactRecord{
			ID:      id,
			Kind:    kind,
			Path:    relArtifactPath(v.OutDir, cmp.Or(path, ev.Message)),
			Title:   title,
			Primary: primary,
		}
		replaced := false
		for i := range v.Artifacts {
			if v.Artifacts[i].ID == rec.ID && v.Artifacts[i].Kind == rec.Kind {
				v.Artifacts[i] = rec
				replaced = true
				break
			}
		}
		if !replaced {
			v.Artifacts = append(v.Artifacts, rec)
		}
		if rec.Primary {
			v.PrimaryArtifact = rec.Path
		}
	}
}

func normalizeRunArtifacts(v *RunView) {
	if v == nil || v.OutDir == "" {
		return
	}
	if v.PrimaryArtifact != "" {
		v.PrimaryArtifact = relArtifactPath(v.OutDir, v.PrimaryArtifact)
	}
	for i := range v.Artifacts {
		v.Artifacts[i].Path = relArtifactPath(v.OutDir, v.Artifacts[i].Path)
	}
}

func relArtifactPath(outDir, p string) string {
	if p == "" || outDir == "" {
		return p
	}
	if !filepath.IsAbs(p) {
		return filepath.ToSlash(filepath.Clean(p))
	}
	if rel, err := filepath.Rel(filepath.Clean(outDir), filepath.Clean(p)); err == nil &&
		rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
		return filepath.ToSlash(rel)
	}
	realOut, err1 := filepath.EvalSymlinks(outDir)
	realP, err2 := filepath.EvalSymlinks(p)
	if err1 == nil && err2 == nil {
		if rel, err := filepath.Rel(realOut, realP); err == nil &&
			rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.ToSlash(filepath.Base(p))
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case json.Number:
		parsed, err := n.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

func cloneRunView(v RunView) RunView {
	v.Artifacts = slices.Clone(v.Artifacts)
	if v.Request != nil {
		req := *v.Request
		req.Args = maps.Clone(req.Args)
		v.Request = &req
	}
	return v
}

func validateRunID(runID string) error {
	trimmed := strings.TrimSpace(runID)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) || strings.ContainsAny(trimmed, `/\`) || strings.Contains(trimmed, "..") {
		return fmt.Errorf("%w: invalid run_id %q", ErrInvalidPath, runID)
	}
	return nil
}

func sanitizeWorkflowName(name string) (string, error) {
	raw := strings.TrimSpace(name)
	if raw == "" || strings.ContainsRune(raw, 0) || strings.ContainsAny(raw, `/\`) || strings.Contains(raw, "..") {
		return "", fmt.Errorf("%w: invalid workflow name %q", ErrInvalidPath, name)
	}
	raw = strings.TrimSuffix(raw, ".dwf.js")
	if !safeWorkflowNameRe.MatchString(raw) {
		return "", fmt.Errorf("%w: workflow name %q must match %s", ErrInvalidPath, name, safeWorkflowNameRe.String())
	}
	return raw, nil
}

func workflowSource(workDir, wfPath string) string {
	wfDir := workflow.WorkflowDir(workDir)
	if isContainedPath(wfDir, wfPath) {
		return "project"
	}
	if globalDir := workflow.GlobalWorkflowDir(); globalDir != "" && isContainedPath(globalDir, wfPath) {
		return "global"
	}
	return "project"
}

func isContainedPath(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func isStrictlyInside(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func writeFileAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func loadHistoricalRun(runDir, runID, workDir string) (RunView, bool) {
	summaryPath := filepath.Join(runDir, "summary.json")
	eventsPath := filepath.Join(runDir, "events.jsonl")

	if raw, err := os.ReadFile(summaryPath); err == nil {
		var sum workflow.RunSummary
		if uerr := json.Unmarshal(raw, &sum); uerr == nil && sum.RunID != "" {
			v := RunView{
				RunID:            sum.RunID,
				ShortID:          sum.ShortID,
				Name:             sum.Name,
				WorkDir:          cmp.Or(workDir, sum.WorkDir),
				OutDir:           runDir,
				Outcome:          sum.Outcome,
				Error:            sum.Error,
				Phase:            sum.Phase,
				StartedAt:        sum.StartedAt,
				FinishedAt:       sum.FinishedAt,
				DurationMS:       sum.DurationMS,
				PromptTokens:     sum.PromptTokens,
				CompletionTokens: sum.CompletionTokens,
				TotalTokens:      sum.TotalTokens,
				AgentCalls:       sum.AgentCalls,
				WorldCalls:       sum.WorldCalls,
				FindingsRecorded: sum.FindingsRecorded,
				PrimaryArtifact:  sum.PrimaryArtifact,
				Artifacts:        sum.Artifacts,
				EventCount:       countFileLines(eventsPath),
				Live:             false,
				Request:          readRunRequest(runDir),
			}
			if v.Outcome == workflow.OutcomeRunning && !isRunLockAlive(runDir) {
				v.Outcome = workflow.OutcomeError
				v.Error = cmp.Or(v.Error, "interrupted")
			}
			normalizeRunArtifacts(&v)
			return v, true
		}
	}

	// Incomplete run: events.jsonl exists without a valid summary.json.
	events, err := readEventsFile(eventsPath)
	if err != nil {
		return RunView{}, false
	}
	v := RunView{
		RunID:      runID,
		WorkDir:    workDir,
		OutDir:     runDir,
		Outcome:    workflow.OutcomeError,
		Error:      "interrupted",
		EventCount: len(events),
		Live:       false,
		Request:    readRunRequest(runDir),
	}
	if idx := strings.LastIndexByte(runID, '-'); idx >= 0 && idx+1 < len(runID) {
		v.ShortID = runID[idx+1:]
	}
	for _, ev := range events {
		if v.StartedAt.IsZero() && !ev.Timestamp.IsZero() {
			v.StartedAt = ev.Timestamp
		}
		if !ev.Timestamp.IsZero() {
			v.FinishedAt = ev.Timestamp
		}
		applyEventToView(&v, ev)
	}
	if v.StartedAt.IsZero() {
		if info, serr := os.Stat(runDir); serr == nil {
			v.StartedAt = info.ModTime().UTC()
		}
	}
	if !v.StartedAt.IsZero() && !v.FinishedAt.IsZero() {
		v.DurationMS = v.FinishedAt.Sub(v.StartedAt).Milliseconds()
	}
	return v, true
}

// readRunRequest loads the request.json sidecar StartRun writes next to summary.json.
func readRunRequest(runDir string) *RunRequest {
	raw, err := os.ReadFile(filepath.Join(runDir, runRequestFile))
	if err != nil {
		return nil
	}
	var req RunRequest
	if err := json.Unmarshal(raw, &req); err != nil || (len(req.Args) == 0 && !req.DryRun && req.Concurrency == 0 && req.MaxTokensBudget == 0 && req.TimeoutSeconds == 0 && req.Model == "") {
		return nil
	}
	req.Args = maps.Clone(req.Args)
	return &req
}

func isRunLockAlive(runDir string) bool {
	raw, err := os.ReadFile(filepath.Join(runDir, ".lock"))
	if err != nil {
		return false
	}
	firstLine, _, _ := strings.Cut(strings.TrimSpace(string(raw)), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(firstLine))
	if err != nil || pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}

func readEventsFile(path string) ([]workflow.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), eventsScanMaxTokenSize)

	var out []workflow.Event
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev workflow.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue
		}
		out = append(out, ev)
	}
	if err := sc.Err(); err != nil {
		return out, err
	}
	return out, nil
}

func countFileLines(path string) int {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), eventsScanMaxTokenSize)
	n := 0
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n
}

func detectContentType(path string, data []byte) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".md", ".markdown":
		return "text/markdown; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".txt", ".log", ".jsonl":
		return "text/plain; charset=utf-8"
	}
	if ct := mime.TypeByExtension(filepath.Ext(path)); ct != "" {
		return ct
	}
	return http.DetectContentType(data)
}
