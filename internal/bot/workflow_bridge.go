package bot

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/agent"
	"github.com/millken/deepai/pkg/workflow"
)

// SetWorkflowManager attaches the workflow service Manager to this bot.Manager
// so every session turn receives workflow_* tools and REST/Schedule integrations.
func (m *Manager) SetWorkflowManager(wf *wfsvc.Manager) {
	m.mu.Lock()
	m.workflow = wf
	m.mu.Unlock()
}

// Workflow returns the attached wfsvc.Manager (may be nil).
func (m *Manager) Workflow() *wfsvc.Manager {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.workflow
}

// WorkflowOnEvent returns a wfsvc.Options.OnEvent callback that publishes
// workflow_run_started, workflow_event, and workflow_run_finished events onto
// m's global "*" event bus.
func WorkflowOnEvent(m *Manager) func(wfsvc.WireEvent) {
	return func(evt wfsvc.WireEvent) {
		now := time.Now().UTC()
		switch evt.Kind {
		case wfsvc.EventRunStarted:
			m.global.publish(Event{
				Type:     EventWorkflowRunStarted,
				Time:     now,
				Workflow: evt.Payload,
			})
		case wfsvc.EventRunEvent:
			payload := map[string]any{
				"run_id":   evt.RunID,
				"work_dir": evt.WorkDir,
				"event":    evt.Payload,
			}
			if wf := m.Workflow(); wf != nil {
				if rv, err := wf.GetRun(evt.RunID, evt.WorkDir); err == nil {
					payload["phase"] = rv.Phase
					payload["total_tokens"] = rv.TotalTokens
					payload["agent_calls"] = rv.AgentCalls
					payload["world_calls"] = rv.WorldCalls
					payload["findings_recorded"] = rv.FindingsRecorded
				}
			}
			m.global.publish(Event{
				Type:     EventWorkflowEvent,
				Time:     now,
				Workflow: payload,
			})
		case wfsvc.EventAuthorEvent:
			payload := map[string]any{"author": true, "work_dir": evt.WorkDir}
			if ev, ok := evt.Payload.(agent.AgentEvent); ok {
				raw, _ := json.Marshal(ev)
				payload["event"] = json.RawMessage(raw)
			}
			m.global.publish(Event{Type: EventWorkflowEvent, Time: now, Workflow: payload})
		case wfsvc.EventRunFinished:
			m.global.publish(Event{
				Type:     EventWorkflowRunFinished,
				Time:     now,
				Workflow: evt.Payload,
			})
			if tap := m.FindingsTap(); tap != nil {
				if rv, ok := evt.Payload.(wfsvc.RunView); ok {
					tap.OnWorkflowFinished(findings.EventRef{
						Plane:           findings.PlaneWorkflow,
						WorkDir:         rv.WorkDir,
						RunID:           rv.RunID,
						WorkflowOutcome: string(rv.Outcome),
						DisableFindings: rv.DisableFindings,
						OccurredAt:      now,
					})
				}
			}
		}
	}
}

// WorkflowRecordFinding returns a wfsvc.Options.RecordFinding callback that writes
// workflow findings directly into m.Findings() (findings.db) when attached.
func WorkflowRecordFinding(m *Manager) func(context.Context, string, string, string, bool, workflow.FindingInput) (string, error) {
	return func(ctx context.Context, workDir, runID, workflowName string, disableFindings bool, item workflow.FindingInput) (string, error) {
		svc := m.Findings()
		if svc == nil {
			return "", nil
		}
		return svc.RecordWorkflowFinding(ctx, findings.WorkflowFindingRequest{
			WorkDir:         workDir,
			RunID:           runID,
			WorkflowName:    workflowName,
			DisableFindings: disableFindings,
			Title:           item.Title,
			Detail:          item.Detail,
			Severity:        item.Severity,
			Files:           item.Files,
			Evidence:        item.Evidence,
			Category:        item.Category,
			Confidence:      item.Confidence,
			Axis:            item.Category,
			DedupKey:        item.DedupKey,
		})
	}
}

func (s *Server) registerWorkflowRoutes() {
	s.mux.Handle("GET /v1/workflows", s.auth(s.handleListWorkflows))
	s.mux.Handle("GET /v1/workflows/script", s.auth(s.handleGetWorkflowScript))
	s.mux.Handle("PUT /v1/workflows/script", s.auth(s.handleSaveWorkflowScript))
	s.mux.Handle("DELETE /v1/workflows/script", s.auth(s.handleDeleteWorkflowScript))
	s.mux.Handle("POST /v1/workflows/promote", s.auth(s.handlePromoteWorkflow))
	s.mux.Handle("POST /v1/workflows/validate", s.auth(s.handleValidateWorkflow))
	s.mux.Handle("POST /v1/workflows/author", s.auth(s.handleAuthorWorkflow))
	s.mux.Handle("POST /v1/workflows/run", s.auth(s.handleRunWorkflow))
	s.mux.Handle("GET /v1/workflows/runs", s.auth(s.handleListWorkflowRuns))
	s.mux.Handle("GET /v1/workflows/runs/{id}", s.auth(s.handleGetWorkflowRun))
	s.mux.Handle("DELETE /v1/workflows/runs/{id}", s.auth(s.handleDeleteWorkflowRun))
	s.mux.Handle("GET /v1/workflows/runs/{id}/events", s.auth(s.handleGetWorkflowRunEvents))
	s.mux.Handle("GET /v1/workflows/runs/{id}/artifacts/{path...}", s.auth(s.handleGetWorkflowArtifact))
	s.mux.Handle("POST /v1/workflows/runs/{id}/cancel", s.auth(s.handleCancelWorkflowRun))
	s.mux.Handle("POST /v1/workflows/clean", s.auth(s.handleCleanWorkflows))
}

func (s *Server) requireWorkflow(w http.ResponseWriter) (*wfsvc.Manager, bool) {
	wf := s.m.Workflow()
	if wf == nil {
		writeError(w, http.StatusNotFound, "not_found", "workflow manager disabled")
		return nil, false
	}
	return wf, true
}

func (s *Server) requireWorkflowWrite(w http.ResponseWriter, r *http.Request) (*wfsvc.Manager, bool) {
	if !principalFromContext(r.Context()).CanWrite() {
		writeError(w, http.StatusForbidden, "forbidden", "readonly token cannot modify workflows")
		return nil, false
	}
	return s.requireWorkflow(w)
}

// validateWorkflowWorkDir enforces the server's workspace boundary policy on
// explicit work_dir query/body parameters. Empty input defers to DefaultWorkDir.
func (s *Server) validateWorkflowWorkDir(w http.ResponseWriter, r *http.Request, raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", true
	}
	canon, err := validateWorkspaceDir(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_path", err.Error())
		return "", false
	}
	defaultCanon := canonicalDir(s.m.opts.WorkDir)
	if !s.m.opts.MultiWorkspace {
		if defaultCanon != "" && canon != defaultCanon {
			writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: %s", ErrForbiddenPath, raw))
			return "", false
		}
		if strings.HasPrefix(raw, "~") {
			return canon, true
		}
		return raw, true
	}
	if !principalFromContext(r.Context()).IsAdmin() {
		allowed := defaultCanon != "" && canon == defaultCanon
		if !allowed {
			for _, ws := range s.m.Workspaces() {
				if canonicalDir(ws) == canon {
					allowed = true
					break
				}
			}
		}
		if !allowed {
			writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: workspace %s is not registered", ErrForbiddenPath, raw))
			return "", false
		}
	}
	if strings.HasPrefix(raw, "~") {
		return canon, true
	}
	return raw, true
}

func (s *Server) isAllowedNonAdminWorkspace(dir string) bool {
	canon := canonicalDir(dir)
	if canon == "" {
		return false
	}
	defaultCanon := canonicalDir(s.m.opts.WorkDir)
	if defaultCanon != "" && canon == defaultCanon {
		return true
	}
	if !s.m.opts.MultiWorkspace {
		return defaultCanon == ""
	}
	for _, ws := range s.m.Workspaces() {
		if canonicalDir(ws) == canon {
			return true
		}
	}
	return false
}

// authorizeWorkflowRunAccess prevents non-admin callers from inspecting, downloading,
// cancelling, or deleting in-memory runs belonging to unregistered workspaces when work_dir is omitted.
func (s *Server) authorizeWorkflowRunAccess(w http.ResponseWriter, r *http.Request, wf *wfsvc.Manager, runID, workDir string) bool {
	if principalFromContext(r.Context()).IsAdmin() {
		return true
	}
	rv, err := wf.GetRun(runID, workDir)
	if err != nil {
		return true
	}
	if rv.WorkDir != "" && !s.isAllowedNonAdminWorkspace(rv.WorkDir) {
		writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: workspace %s is not registered", ErrForbiddenPath, rv.WorkDir))
		return false
	}
	return true
}

func workflowErrorStatus(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, wfsvc.ErrInvalidPath):
		writeError(w, http.StatusBadRequest, "invalid_path", err.Error())
	case errors.Is(err, wfsvc.ErrWorkflowExists):
		writeError(w, http.StatusConflict, "already_exists", err.Error())
	case errors.Is(err, wfsvc.ErrRunActive):
		writeError(w, http.StatusConflict, "run_active", err.Error())
	case errors.Is(err, wfsvc.ErrWorkflowNotFound), errors.Is(err, wfsvc.ErrRunNotFound), errors.Is(err, fs.ErrNotExist):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	default:
		writeError(w, http.StatusBadRequest, "workflow_error", err.Error())
	}
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	list, err := wf.ListWorkflows(workDir)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	if list == nil {
		list = []wfsvc.WorkflowDescriptor{}
	}
	resolved := cmp.Or(workDir, s.m.opts.WorkDir)
	writeJSON(w, http.StatusOK, map[string]any{
		"workflows": list,
		"work_dir":  resolved,
	})
}

func (s *Server) handleGetWorkflowScript(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	detail, err := wf.GetScript(workDir, name)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleSaveWorkflowScript(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		WorkDir    string `json:"work_dir"`
		Scope      string `json:"scope"`
		Name       string `json:"name"`
		SourceCode string `json:"source_code"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	if strings.EqualFold(strings.TrimSpace(req.Scope), "global") && !principalFromContext(r.Context()).IsAdmin() {
		writeError(w, http.StatusForbidden, "forbidden", "admin token required to modify global workflows")
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	detail, err := wf.SaveScriptInScope(workDir, strings.TrimSpace(req.Scope), strings.TrimSpace(req.Name), req.SourceCode)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handlePromoteWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	if !principalFromContext(r.Context()).IsAdmin() {
		writeError(w, http.StatusForbidden, "forbidden", "admin token required to promote global workflows")
		return
	}
	var req struct {
		WorkDir    string `json:"work_dir"`
		Name       string `json:"name"`
		TargetName string `json:"target_name"`
		Overwrite  bool   `json:"overwrite"`
		Move       bool   `json:"move"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	detail, err := wf.PromoteToGlobal(wfsvc.PromoteRequest{
		WorkDir:    workDir,
		Name:       strings.TrimSpace(req.Name),
		TargetName: strings.TrimSpace(req.TargetName),
		Overwrite:  req.Overwrite,
		Move:       req.Move,
	})
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleValidateWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		WorkDir    string `json:"work_dir"`
		Name       string `json:"name"`
		SourceCode string `json:"source_code"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	rep, err := wf.Validate(workDir, strings.TrimSpace(req.Name), req.SourceCode)
	if err != nil && len(rep.Errors) == 0 && rep.Header.Name == "" {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Valid bool `json:"valid"`
		workflow.ValidationReport
	}{
		Valid:            err == nil && len(rep.Errors) == 0,
		ValidationReport: rep,
	})
}

func (s *Server) handleAuthorWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		WorkDir    string `json:"work_dir"`
		Goal       string `json:"goal"`
		OutputPath string `json:"output_path"`
		Model      string `json:"model"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	res, err := wf.Author(r.Context(), wfsvc.AuthorRequest{
		WorkDir:    workDir,
		Goal:       req.Goal,
		OutputPath: strings.TrimSpace(req.OutputPath),
		Model:      strings.TrimSpace(req.Model),
	})
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRunWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		WorkDir         string            `json:"work_dir"`
		Name            string            `json:"name"`
		Args            map[string]string `json:"args"`
		DryRun          bool              `json:"dry_run"`
		Concurrency     int               `json:"concurrency"`
		MaxTokensBudget int64             `json:"max_tokens_budget"`
		TimeoutSeconds  int               `json:"timeout_seconds"`
		Model           string            `json:"model"`
		DisableFindings bool              `json:"disable_findings"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	rv, err := wf.StartRun(r.Context(), wfsvc.RunRequest{
		WorkDir:         workDir,
		Name:            strings.TrimSpace(req.Name),
		Args:            req.Args,
		DryRun:          req.DryRun,
		Concurrency:     req.Concurrency,
		MaxTokensBudget: req.MaxTokensBudget,
		TimeoutSeconds:  req.TimeoutSeconds,
		Model:           strings.TrimSpace(req.Model),
		TriggerSource:   "api",
		DisableFindings: req.DisableFindings,
	})
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, rv)
}

func (s *Server) handleListWorkflowRuns(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runs, err := wf.ListRuns(workDir, limit)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	if runs == nil {
		runs = []wfsvc.RunView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) handleGetWorkflowRun(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runID := r.PathValue("id")
	if !s.authorizeWorkflowRunAccess(w, r, wf, runID, workDir) {
		return
	}
	rv, err := wf.GetRun(runID, workDir)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rv)
}

func (s *Server) handleGetWorkflowRunEvents(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	since, _ := strconv.Atoi(r.URL.Query().Get("since"))
	limit := 200
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			limit = n
		}
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runID := r.PathValue("id")
	if !s.authorizeWorkflowRunAccess(w, r, wf, runID, workDir) {
		return
	}
	events, total, err := wf.GetRunEvents(runID, workDir, since, limit)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	if events == nil {
		events = []workflow.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events": events,
		"total":  total,
	})
}

func (s *Server) handleGetWorkflowArtifact(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflow(w)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runID := r.PathValue("id")
	if !s.authorizeWorkflowRunAccess(w, r, wf, runID, workDir) {
		return
	}
	relPath := r.PathValue("path")
	data, ct, err := wf.ReadArtifact(runID, workDir, relPath)
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	w.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	if shouldForceAttachment(relPath, ct) {
		safeName := sanitizeAttachmentName(filepath.Base(relPath))
		w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": safeName}))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleDeleteWorkflowScript(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	scope := strings.TrimSpace(r.URL.Query().Get("scope"))
	if scope == "" {
		scope = "project"
	}
	if strings.EqualFold(scope, "global") && !principalFromContext(r.Context()).IsAdmin() {
		writeError(w, http.StatusForbidden, "forbidden", "admin token required to delete global workflows")
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	if err := wf.DeleteScript(workDir, scope, name); err != nil {
		workflowErrorStatus(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDeleteWorkflowRun(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runID := r.PathValue("id")
	if !s.authorizeWorkflowRunAccess(w, r, wf, runID, workDir) {
		return
	}
	if err := wf.DeleteRun(runID, workDir); err != nil {
		workflowErrorStatus(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleCancelWorkflowRun(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	workDir, ok := s.validateWorkflowWorkDir(w, r, r.URL.Query().Get("work_dir"))
	if !ok {
		return
	}
	runID := r.PathValue("id")
	if !s.authorizeWorkflowRunAccess(w, r, wf, runID, workDir) {
		return
	}
	if err := wf.CancelRunInWorkDir(runID, workDir); err != nil {
		workflowErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

type workflowCleanSkipped struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type workflowCleanResponse struct {
	RemovedRuns      []string               `json:"removed_runs"`
	RemovedWorktrees []string               `json:"removed_worktrees"`
	Skipped          []workflowCleanSkipped `json:"skipped"`
	FreedBytes       int64                  `json:"freed_bytes"`
}

func (s *Server) handleCleanWorkflows(w http.ResponseWriter, r *http.Request) {
	wf, ok := s.requireWorkflowWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		WorkDir        string `json:"work_dir"`
		OlderThanHours int    `json:"older_than_hours"`
		DryRun         bool   `json:"dry_run"`
	}
	if !readJSON(w, r, &req, true) {
		return
	}
	hours := req.OlderThanHours
	if hours <= 0 {
		hours = 168
	}
	olderThan := time.Duration(hours) * time.Hour
	workDir, ok := s.validateWorkflowWorkDir(w, r, req.WorkDir)
	if !ok {
		return
	}
	res, err := wf.Clean(r.Context(), workDir, workflow.CleanOptions{
		OlderThan: olderThan,
		DryRun:    req.DryRun,
	})
	if err != nil {
		workflowErrorStatus(w, err)
		return
	}
	out := workflowCleanResponse{
		RemovedRuns:      res.RemovedRuns,
		RemovedWorktrees: res.RemovedWorktrees,
		Skipped:          make([]workflowCleanSkipped, 0, len(res.SkippedWorktrees)),
	}
	if out.RemovedRuns == nil {
		out.RemovedRuns = []string{}
	}
	if out.RemovedWorktrees == nil {
		out.RemovedWorktrees = []string{}
	}
	if req.DryRun {
		for _, p := range out.RemovedRuns {
			out.FreedBytes += dirSizeBytes(p)
		}
		for _, p := range out.RemovedWorktrees {
			out.FreedBytes += dirSizeBytes(p)
		}
	}
	for _, sk := range res.SkippedWorktrees {
		out.Skipped = append(out.Skipped, workflowCleanSkipped{Path: sk.Path, Reason: sk.Reason})
	}
	writeJSON(w, http.StatusOK, out)
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, ferr := d.Info(); ferr == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}
