package bot

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai-deck/internal/swarm"
	"github.com/millken/deepai/pkg/agent"
	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/tools"
)

// SetSwarmManager attaches the heterogeneous Swarm Manager to this bot.Manager
// so eligible session turns receive swarm tools, /swarm kickoff instructions,
// and live SSE/WS swarm_* broadcasts.
func (m *Manager) SetSwarmManager(sm *swarm.Manager) {
	m.mu.Lock()
	m.swarm = sm
	m.mu.Unlock()
}

// Swarm returns the attached swarm.Manager (may be nil).
func (m *Manager) Swarm() *swarm.Manager {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.swarm
}

func formatToolActivity(te *agent.ToolCallEvent) string {
	if te == nil {
		return ""
	}
	detail := ""
	for _, key := range []string{"command", "path", "pattern", "action", "name", "title", "text"} {
		if v, ok := te.Arguments[key].(string); ok && strings.TrimSpace(v) != "" {
			detail = strings.TrimSpace(v)
			break
		}
	}
	if detail == "" {
		return "Running " + te.Name
	}
	detail = strings.Join(strings.Fields(detail), " ")
	if runes := []rune(detail); len(runes) > 56 {
		detail = string(runes[:56]) + "…"
	}
	return "Running " + te.Name + " (" + detail + ")"
}

// SwarmHost adapts bot.Manager + bot.Runtime to swarm.Host.
type SwarmHost struct {
	Manager *Manager
}

var (
	_ swarm.Host                       = (*SwarmHost)(nil)
	_ swarm.BotDriverChecker           = (*SwarmHost)(nil)
	_ swarm.CoordinatorHistoryProvider = (*SwarmHost)(nil)
)

func (h *SwarmHost) HasNativeModel(alias string) bool {
	return h.Manager.opts.Runtime.HasModel(alias)
}

func (h *SwarmHost) DefaultNativeModel() string {
	return h.Manager.opts.Runtime.DefaultModel()
}

func (h *SwarmHost) NativeModels() []string {
	info := h.Manager.opts.Runtime.Info()
	out := make([]string, 0, len(info.Models))
	for _, mi := range info.Models {
		out = append(out, mi.Name)
	}
	return out
}

func (h *SwarmHost) CheckBotDriverAllowed(ctx context.Context, botID, driver string) error {
	if driver == "" || driver == swarm.DriverDeepAI || h.Manager == nil || h.Manager.bots == nil {
		return nil
	}
	bid := effectiveBotID(botID)
	profile, err := h.Manager.bots.GetBot(ctx, bid)
	if err != nil {
		return err
	}
	if len(profile.ToolAllowlist) > 0 && !tools.MatchAllowlist("bash", profile.ToolAllowlist) {
		return fmt.Errorf("%w: bot %q tool allowlist forbids external CLI subprocess driver %q", swarm.ErrForbidden, bid, driver)
	}
	return nil
}

func (h *SwarmHost) CoordinatorHistory(botID, sessionID string) []models.Message {
	if h.Manager == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	_, msgs, err := h.Manager.GetSessionForBot(effectiveBotID(botID), sessionID)
	if err != nil {
		return nil
	}
	return msgs
}

func (h *SwarmHost) RunNativeWorkerTurn(ctx context.Context, req swarm.NativeTurnRequest) (swarm.NativeTurnResult, error) {
	conv, err := h.Manager.opts.Runtime.NewConversation(req.SessionID)
	if err != nil {
		return swarm.NativeTurnResult{}, err
	}
	defer func() { _ = conv.Close() }()

	botID := effectiveBotID(req.BotID)
	var botAllowlist []string
	var botExt BotExtensions
	if h.Manager.bots != nil {
		if profile, perr := h.Manager.bots.GetBot(ctx, botID); perr == nil {
			botAllowlist = profile.ToolAllowlist
			botExt = profile.Extensions.Clone()
		}
	}

	model := strings.TrimSpace(req.Model)
	if model == "" || !h.Manager.opts.Runtime.HasModel(model) {
		model = h.Manager.opts.Runtime.DefaultModel()
	}
	var allowlist []string
	if req.Permission == swarm.PermReadOnly {
		allowlist = []string{"read_file", "glob", "grep", "code_map", "run_code"}
	}
	out, err := conv.RunTurn(ctx, TurnInput{
		SessionID:         req.SessionID,
		TurnID:            "swturn_" + randomHex(6),
		Model:             model,
		Messages:          req.History,
		BotID:             botID,
		MemoryUserID:      "bot:" + botID,
		BotToolAllowlist:  botAllowlist,
		Extensions:        botExt,
		SystemPromptExtra: req.SystemPrompt,
		ToolAllowlist:     allowlist,
		WorkDir:           req.WorkDir,
		WriteRoot:         req.WriteRoot,
		ExtraTools:        req.ExtraTools,
		NonInteractive:    true,
		DisableSelfTrain:  true,
		DisableFindings:   req.DisableFindings,
		Emit: func(evt Event) {
			if req.OnActivity == nil {
				return
			}
			switch evt.Type {
			case EventProgress:
				req.OnActivity("thinking...")
			case EventToolCallStart:
				if evt.Tool != nil {
					req.OnActivity(formatToolActivity(evt.Tool))
				}
			case EventTextDelta:
				req.OnActivity("writing response...")
			}
		},
	})
	if out == nil {
		return swarm.NativeTurnResult{}, err
	}
	return swarm.NativeTurnResult{
		Messages:    out.Messages,
		FinalOutput: out.FinalOutput,
		Steps:       out.ToolCalls + out.LLMTurns,
	}, err
}

func (h *SwarmHost) WakeCoordinator(ctx context.Context, botID, sessionID, prompt string) error {
	_, err := h.Manager.SubmitForBot(botID, sessionID, SendRequest{
		Content: prompt,
		Mode:    SendModeQueue,
	}, SendOptions{
		Metadata:        map[string]string{"source": "swarm"},
		DisableFindings: findings.DisableFindingsFromContext(ctx),
	})
	return err
}

func (h *SwarmHost) PublishSwarmEvent(botID, coordSessionID string, evt swarm.SwarmWireEvent) {
	var et EventType
	switch evt.Kind {
	case "swarm_message":
		et = EventSwarmMessage
	case "swarm_alert":
		et = EventSwarmAlert
	default:
		et = EventSwarmUpdated
	}
	wire := Event{
		BotID:     effectiveBotID(botID),
		SessionID: coordSessionID,
		Type:      et,
		Time:      time.Now().UTC(),
		Swarm:     evt.Payload,
	}
	h.Manager.global.publish(wire)
	if coordSessionID == "" {
		return
	}
	h.Manager.mu.Lock()
	s := h.Manager.sessions[coordSessionID]
	h.Manager.mu.Unlock()
	if s != nil {
		s.bus.publish(wire)
	}
	if tap := h.Manager.FindingsTap(); tap != nil && (evt.Kind == "swarm_updated" || evt.Kind == "swarm_alert") {
		var errKind string
		if evt.Kind == "swarm_alert" {
			if al, ok := evt.Payload.(swarm.Alert); ok {
				errKind = al.Kind
			}
		}
		tap.OnSwarmEvent(findings.EventRef{
			Plane:           findings.PlaneSwarm,
			BotID:           wire.BotID,
			WorkDir:         evt.WorkDir,
			SessionID:       coordSessionID,
			SwarmID:         evt.SwarmID,
			CompletedEdge:   evt.CompletedEdge,
			HasReviewerPost: evt.HasReviewerPost,
			ErrorKind:       errKind,
			DisableFindings: evt.DisableFindings,
			OccurredAt:      wire.Time,
		})
	}
}

func (s *Server) registerSwarmRoutes() {
	s.mux.Handle("GET /v1/swarms/config", s.auth(s.handleGetSwarmConfig))
	s.mux.Handle("PUT /v1/swarms/config", s.auth(s.handlePutSwarmConfig))
	s.mux.Handle("PATCH /v1/swarms/config", s.auth(s.handlePatchSwarmConfig))
	s.mux.Handle("GET /v1/swarms", s.auth(s.handleListSwarms))
	s.mux.Handle("POST /v1/swarms", s.auth(s.handleCreateSwarm))
	s.mux.Handle("GET /v1/swarms/{id}", s.swarmOrAppAuth(s.handleGetSwarm))
	s.mux.Handle("GET /v1/swarms/{id}/messages", s.swarmOrAppAuth(s.handleGetSwarmMessages))
	s.mux.Handle("POST /v1/swarms/{id}/messages", s.swarmOrAppAuth(s.handlePostSwarmMessage))
	s.mux.Handle("POST /v1/swarms/{id}/members", s.auth(s.handleAddSwarmMember))
	s.mux.Handle("PATCH /v1/swarms/{id}/members/{name}", s.auth(s.handleUpdateSwarmMember))
	s.mux.Handle("GET /v1/swarms/{id}/members/{name}/diff", s.auth(s.handleGetSwarmDiff))
	s.mux.Handle("GET /v1/swarms/{id}/members/{name}/transcript", s.auth(s.handleGetSwarmTranscript))
	s.mux.Handle("POST /v1/swarms/{id}/finish", s.auth(s.handleFinishSwarm))
	s.mux.Handle("POST /v1/swarms/{id}/kill", s.auth(s.handleKillSwarmMember))
}

func (s *Server) requireSwarmWrite(w http.ResponseWriter, r *http.Request) (*swarm.Manager, bool) {
	if !principalFromContext(r.Context()).CanWrite() {
		writeError(w, http.StatusForbidden, "forbidden", "readonly token cannot modify swarms")
		return nil, false
	}
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return nil, false
	}
	return sm, true
}

func (s *Server) requireSwarmAdmin(w http.ResponseWriter, r *http.Request) (*swarm.Manager, bool) {
	if !principalFromContext(r.Context()).IsAdmin() {
		writeError(w, http.StatusForbidden, "forbidden", "admin role required to modify global swarm config")
		return nil, false
	}
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return nil, false
	}
	return sm, true
}

// authorizeSwarmAccess checks that an app-authenticated principal is allowed to
// access the bot that owns swarmID. Member-token requests are already bound to
// a single swarm by swarmOrAppAuth.
func (s *Server) authorizeSwarmAccess(w http.ResponseWriter, r *http.Request, sm *swarm.Manager, swarmID string) bool {
	if member, _ := r.Context().Value(swarmMemberCtxKey{}).(string); member != "" {
		return true
	}
	botID, err := sm.SwarmBotID(swarmID)
	if err != nil {
		swarmErrorStatus(w, err)
		return false
	}
	if !principalFromContext(r.Context()).AllowsBot(botID) {
		writeError(w, http.StatusForbidden, "forbidden", "token not authorized for bot "+effectiveBotID(botID))
		return false
	}
	return true
}

func (s *Server) handleGetSwarmConfig(w http.ResponseWriter, _ *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	var native []string
	for _, mi := range s.m.opts.Runtime.Info().Models {
		native = append(native, mi.Name)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"config":        sm.GetConfig(),
		"native_models": native,
		"cli_drivers":   swarm.AvailableCLIDrivers(),
	})
}

func (s *Server) handlePutSwarmConfig(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmAdmin(w, r)
	if !ok {
		return
	}
	var req swarm.SwarmConfig
	if !readJSON(w, r, &req, false) {
		return
	}
	saved, err := sm.SetConfig(req)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"config": saved})
}

func (s *Server) handlePatchSwarmConfig(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmAdmin(w, r)
	if !ok {
		return
	}
	var req swarm.SwarmConfig
	if !readJSON(w, r, &req, false) {
		return
	}
	saved, err := sm.PatchConfig(req)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"config": saved})
}

func (s *Server) handleCreateSwarm(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmWrite(w, r)
	if !ok {
		return
	}
	var req struct {
		Title            string                   `json:"title"`
		Prompt           string                   `json:"prompt"`
		WorkDir          string                   `json:"work_dir"`
		BotID            string                   `json:"bot_id"`
		SessionID        string                   `json:"session_id"`
		CoordinatorModel string                   `json:"coordinator_model"`
		Coding           *swarm.RoleModelConfig   `json:"coding"`
		Review           *swarm.RoleModelConfig   `json:"review"`
		Members          []swarm.AddMemberRequest `json:"members"`
		DisableFindings  bool                     `json:"disable_findings"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	p := principalFromContext(r.Context())
	botID := effectiveBotID(req.BotID)
	if !p.AllowsBot(botID) {
		writeError(w, http.StatusForbidden, "forbidden", "token not authorized for bot "+botID)
		return
	}
	var override *swarm.SwarmConfig
	if strings.TrimSpace(req.CoordinatorModel) != "" || req.Coding != nil || req.Review != nil {
		ov := swarm.SwarmConfig{CoordinatorModel: strings.TrimSpace(req.CoordinatorModel)}
		if req.Coding != nil {
			ov.Coding = *req.Coding
		}
		if req.Review != nil {
			ov.Review = *req.Review
		}
		override = &ov
	}
	coordModel := cmp.Or(strings.TrimSpace(req.CoordinatorModel), sm.GetConfig().CoordinatorModel)
	if coordModel != "" && !s.m.opts.Runtime.HasModel(coordModel) {
		writeError(w, http.StatusBadRequest, "invalid_model", "unknown coordinator model: "+coordModel)
		return
	}
	sessionID := strings.TrimSpace(req.SessionID)
	workDir := strings.TrimSpace(req.WorkDir)
	if sessionID != "" {
		sess, _, err := s.m.GetSessionForBot(botID, sessionID)
		if err != nil {
			s.writeErr(w, err)
			return
		}
		if workDir == "" {
			workDir = sess.WorkDir
		} else {
			canon, wdErr := validateWorkspaceDir(workDir)
			if wdErr != nil {
				writeError(w, http.StatusBadRequest, "invalid_path", wdErr.Error())
				return
			}
			if sess.WorkDir != "" && canon != canonicalDir(sess.WorkDir) {
				writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: work_dir does not match session workspace", ErrForbiddenPath))
				return
			}
			if !s.m.opts.MultiWorkspace && s.m.opts.WorkDir != "" && canon != canonicalDir(s.m.opts.WorkDir) {
				writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: %s", ErrForbiddenPath, workDir))
				return
			}
			workDir = cmp.Or(sess.WorkDir, canon)
		}
	} else if workDir != "" {
		canon, wdErr := validateWorkspaceDir(workDir)
		if wdErr != nil {
			writeError(w, http.StatusBadRequest, "invalid_path", wdErr.Error())
			return
		}
		if !s.m.opts.MultiWorkspace && s.m.opts.WorkDir != "" && canon != canonicalDir(s.m.opts.WorkDir) {
			writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: %s", ErrForbiddenPath, workDir))
			return
		}
		if !p.IsAdmin() && !s.isAllowedNonAdminWorkspace(canon) {
			writeError(w, http.StatusForbidden, "forbidden_path", fmt.Sprintf("%s: workspace %s is not registered", ErrForbiddenPath, workDir))
			return
		}
		workDir = canon
	}
	st, outSessionID, turnID, submitErr, err := s.m.launchSwarm(r.Context(), sm, botID, sessionID, workDir, req.Title, req.Prompt, coordModel, override, req.Members, req.DisableFindings)
	if submitErr != nil {
		s.writeErr(w, submitErr)
		return
	}
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	snap, err := sm.GetSnapshot(st.ID, 50, 0)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"swarm":      snap,
		"session_id": outSessionID,
		"turn_id":    turnID,
	})
}

func (m *Manager) launchSwarm(
	ctx context.Context,
	sm *swarm.Manager,
	botID, sessionID, workDir, title, prompt, coordModel string,
	override *swarm.SwarmConfig,
	members []swarm.AddMemberRequest,
	disableFindings bool,
) (st *swarm.SwarmState, outSessionID, turnID string, botErr, swarmErr error) {
	if sessionID == "" {
		sess, err := m.CreateSessionForBot(botID, CreateSessionRequest{
			Title:   title,
			Model:   coordModel,
			WorkDir: workDir,
		})
		if err != nil {
			return nil, "", "", err, nil
		}
		sessionID = sess.ID
		workDir = sess.WorkDir
	}
	disableFindings = disableFindings || m.sessionDisableFindings(sessionID)
	st, err := sm.EnsureSwarm(botID, sessionID, workDir, title, disableFindings)
	if err != nil {
		return nil, sessionID, "", nil, err
	}
	if override != nil {
		if _, err := sm.SetSwarmConfig(st.ID, override); err != nil {
			return st, sessionID, "", nil, err
		}
	}
	for _, mreq := range members {
		if mreq.AddedBy == "" {
			mreq.AddedBy = "user"
		}
		if _, err := sm.AddMembers(ctx, st.ID, mreq); err != nil {
			return st, sessionID, "", nil, err
		}
	}
	if p := strings.TrimSpace(prompt); p != "" {
		if !strings.HasPrefix(strings.ToLower(p), "/swarm") {
			p = "/swarm " + p
		}
		res, err := m.SubmitForBot(botID, sessionID, SendRequest{
			Content: p,
			Model:   coordModel,
			Mode:    SendModeQueue,
		}, SendOptions{DisableFindings: st.DisableFindings})
		if err != nil {
			return st, sessionID, "", err, nil
		}
		if res.Turn != nil {
			turnID = res.Turn.ID
		}
	}
	return st, sessionID, turnID, nil, nil
}

func (s *Server) handleAddSwarmMember(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmWrite(w, r)
	if !ok {
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	var req struct {
		Name       string   `json:"name"`
		Role       string   `json:"role"`
		Driver     string   `json:"driver"`
		Model      string   `json:"model"`
		Permission string   `json:"permission"`
		Workspace  string   `json:"workspace"`
		Brief      string   `json:"brief"`
		Fork       string   `json:"fork"`
		Tasks      []string `json:"tasks"`
		Count      int      `json:"n"`
		Channels   []string `json:"channels"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	views, err := sm.AddMembers(r.Context(), r.PathValue("id"), swarm.AddMemberRequest{
		Name:          req.Name,
		Role:          req.Role,
		Driver:        req.Driver,
		Model:         req.Model,
		Permission:    req.Permission,
		WorkspaceMode: req.Workspace,
		Brief:         req.Brief,
		Fork:          req.Fork,
		Tasks:         req.Tasks,
		Count:         req.Count,
		Channels:      req.Channels,
		AddedBy:       "user",
	})
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	if len(views) == 1 {
		writeJSON(w, http.StatusCreated, views[0])
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"members": views})
}

func (s *Server) handleUpdateSwarmMember(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmWrite(w, r)
	if !ok {
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	var req struct {
		Driver string `json:"driver"`
		Model  string `json:"model"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	mv, err := sm.SwitchModel(r.PathValue("id"), r.PathValue("name"), req.Driver, req.Model)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mv)
}

func (s *Server) handleFinishSwarm(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmWrite(w, r)
	if !ok {
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	var req struct {
		Summary string `json:"summary"`
		Force   bool   `json:"force"`
	}
	if !readJSON(w, r, &req, true) {
		return
	}
	id := r.PathValue("id")
	if err := sm.FinishSwarmWithForce(r.Context(), id, "user", req.Summary, req.Force); err != nil {
		swarmErrorStatus(w, err)
		return
	}
	snap, err := sm.GetSnapshot(id, 50, 0)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type swarmMemberCtxKey struct{}

// swarmOrAppAuth accepts either the app's normal Bearer token or a valid
// per-member X-Swarm-Member-Token issued to a CLI worker subprocess.
func (s *Server) swarmOrAppAuth(h http.HandlerFunc) http.Handler {
	appWrapped := s.auth(h)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mTok := strings.TrimSpace(r.Header.Get("X-Swarm-Member-Token")); mTok != "" {
			sm := s.m.Swarm()
			if sm == nil {
				writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
				return
			}
			member, ok := sm.ValidateMemberToken(r.PathValue("id"), mTok)
			if !ok {
				writeError(w, http.StatusUnauthorized, "unauthorized", "invalid swarm member token")
				return
			}
			ctx := context.WithValue(r.Context(), swarmMemberCtxKey{}, member)
			h(w, r.WithContext(ctx))
			return
		}
		appWrapped.ServeHTTP(w, r)
	})
}

func swarmErrorStatus(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, swarm.ErrSwarmNotFound), errors.Is(err, swarm.ErrMemberNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, swarm.ErrForbidden):
		writeError(w, http.StatusForbidden, "forbidden", err.Error())
	case errors.Is(err, swarm.ErrUnmergedWork):
		writeError(w, http.StatusConflict, "unmerged_work", err.Error())
	default:
		writeError(w, http.StatusBadRequest, "swarm_error", err.Error())
	}
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeJSON(w, http.StatusOK, map[string]any{"swarms": []any{}})
		return
	}
	list := sm.ListSwarms(strings.TrimSpace(r.URL.Query().Get("session_id")), strings.TrimSpace(r.URL.Query().Get("work_dir")))
	p := principalFromContext(r.Context())
	filtered := make([]swarm.SwarmSummary, 0, len(list))
	for _, item := range list {
		if p.AllowsBot(item.BotID) {
			filtered = append(filtered, item)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"swarms": filtered})
}

func (s *Server) handleGetSwarm(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
	before, _ := strconv.Atoi(r.URL.Query().Get("before"))
	snap, err := sm.GetSnapshot(r.PathValue("id"), tail, before)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleGetSwarmMessages(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	ch := strings.TrimSpace(r.URL.Query().Get("channel"))
	// Only member-token requests advance that member's read cursor; external
	// app-token GETs pass reader="" so read-only queries never mutate state.
	reader, _ := r.Context().Value(swarmMemberCtxKey{}).(string)
	msgs, head, _, err := sm.ReadBoard(r.PathValue("id"), reader, since, limit, ch)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	if msgs == nil {
		msgs = []swarm.BoardMessage{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"head_seq": head, "messages": msgs})
}

func (s *Server) handlePostSwarmMessage(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	var req struct {
		Text    string `json:"text"`
		Channel string `json:"channel"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	sender, _ := r.Context().Value(swarmMemberCtxKey{}).(string)
	if sender == "" {
		sender = "user"
	}
	msg, err := sm.PostMessage(r.PathValue("id"), sender, req.Channel, req.Text)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	if sender == "user" && (containsStr(msg.Mentions, "coordinator") || msg.All) {
		if snap, serr := sm.GetSnapshot(r.PathValue("id"), 5, 0); serr == nil && snap.CoordinatorSessionID != "" {
			prompt := fmt.Sprintf("<swarm_wakeup swarm_id=%q>\nUser posted #%d on the swarm board:\n%s\n</swarm_wakeup>", snap.ID, msg.Seq, msg.Text)
			go func() {
				_, _ = s.m.SubmitForBot(snap.BotID, snap.CoordinatorSessionID, SendRequest{Content: prompt, Mode: SendModeQueue}, SendOptions{Metadata: map[string]string{"source": "swarm"}, DisableFindings: snap.DisableFindings})
			}()
		}
	}
	writeJSON(w, http.StatusCreated, msg)
}

func (s *Server) handleGetSwarmDiff(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	rep, err := sm.GetMemberDiff(r.Context(), r.PathValue("id"), r.PathValue("name"))
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleGetSwarmTranscript(w http.ResponseWriter, r *http.Request) {
	sm := s.m.Swarm()
	if sm == nil {
		writeError(w, http.StatusNotFound, "not_found", "swarm manager disabled")
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	entries, err := sm.GetMemberTranscript(r.PathValue("id"), r.PathValue("name"), limit)
	if err != nil {
		swarmErrorStatus(w, err)
		return
	}
	if entries == nil {
		entries = []swarm.TranscriptEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (s *Server) handleKillSwarmMember(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.requireSwarmWrite(w, r)
	if !ok {
		return
	}
	if !s.authorizeSwarmAccess(w, r, sm, r.PathValue("id")) {
		return
	}
	var req struct {
		Name  string `json:"name"`
		All   bool   `json:"all"`
		Force bool   `json:"force"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	if req.All {
		if err := sm.KillAll(r.Context(), r.PathValue("id"), req.Force); err != nil {
			swarmErrorStatus(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	}
	if err := sm.KillMember(r.Context(), r.PathValue("id"), "user", req.Name, req.Force); err != nil {
		swarmErrorStatus(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func containsStr(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

var _ = json.Marshal
