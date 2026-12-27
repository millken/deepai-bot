package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

// CoordinatorKickoffPrompt is injected when the user sends a message starting with /swarm.
const CoordinatorKickoffPrompt = `You are the swarm coordinator.
Your hands are the swarm tools: swarm (title, plan, models, status, add, model, kill, channel, finish), post_message, read_board, and swarm_wait.
1. Call swarm{action:"models"} if you need to check available native models and local CLI drivers (claude, agy, codex, opencode, cursor).
2. Avoid deep solo investigation inline: do at most 1–2 quick orientation calls (e.g. code_map or glob) only if needed, then immediately dispatch workers.
3. Set a concise swarm title with swarm{action:"title", title:"..."} and call swarm{action:"plan", goal_title:"...", goal_line:"...", tasks:{...}, threads:[...]} so the Overview panel shows live progress.
4. Add workers with non-overlapping ownership via swarm{action:"add", name:"...", driver:"deepai|claude|agy|codex", model:"...", role:"worker|reviewer", permission:"readonly|edit|full", workspace:"inherit|share|branch", brief:"..."}.
   - Use workspace:"share" (git worktree) for coding workers that edit files in parallel.
   - Use permission:"readonly" for independent reviewers (e.g. agy or claude reviewer).
5. Do NOT do heavy reading, searching, or coding inline. Once workers are briefed, summarize the swarm setup briefly and end your turn — workers run concurrently and wake you automatically via @coordinator.
6. If a CLI driver fails with an auth error (e.g. login required), do NOT retry the same driver — immediately fall back to another working driver (agy, deepai, opencode) or finish with available results.
7. When delivering your final summary to the user, call swarm{action:"finish", summary:"..."} (or post "[done] <summary>" with no @mentions) to close the swarm cleanly.`

func kickoffSwarmTitle(trimmed string) string {
	rest := strings.TrimSpace(trimmed[len("/swarm"):])
	if line, _, ok := strings.Cut(rest, "\n"); ok {
		rest = strings.TrimSpace(line)
	}
	if rest == "" {
		return "Swarm"
	}
	runes := []rune(rest)
	if len(runes) > 48 {
		return string(runes[:48]) + "…"
	}
	return rest
}

func formatRoleDefault(rc RoleModelConfig) string {
	var parts []string
	if rc.Driver != "" {
		parts = append(parts, "driver="+rc.Driver)
	}
	if rc.Model != "" {
		parts = append(parts, "model="+rc.Model)
	}
	if rc.Workspace != "" {
		parts = append(parts, "workspace="+rc.Workspace)
	}
	if rc.Permission != "" {
		parts = append(parts, "permission="+rc.Permission)
	}
	return strings.Join(parts, ", ")
}

func buildCoordinatorKickoffPrompt(cfg SwarmConfig) string {
	var lines []string
	if s := formatRoleDefault(cfg.Coding); s != "" {
		lines = append(lines, "- coding (role=worker): "+s)
	}
	if s := formatRoleDefault(cfg.Review); s != "" {
		lines = append(lines, "- review (role=reviewer): "+s)
	}
	if len(lines) == 0 {
		return CoordinatorKickoffPrompt
	}
	return CoordinatorKickoffPrompt + "\n\nConfigured role defaults (use unless the user overrides in this task):\n" + strings.Join(lines, "\n")
}

// SessionTurnHook returns the tools and optional prompt instructions to attach to
// a bot session's turn. Used by bot.Manager right before calling conv.RunTurn.
func (m *Manager) SessionTurnHook(botID, sessionID, workDir, userContent string, disableFindings bool) (extraTools []models.Tool, promptExtra string, swarmID string) {
	swarmID = m.SwarmIDForSession(sessionID)
	trimmed := strings.TrimSpace(userContent)
	lower := strings.ToLower(trimmed)
	isKickoff := strings.HasPrefix(lower, "/swarm ") || lower == "/swarm"
	if isKickoff && sessionID != "" {
		if st, err := m.EnsureSwarm(botID, sessionID, workDir, kickoffSwarmTitle(trimmed), disableFindings); err == nil {
			swarmID = st.ID
		}
	} else if swarmID != "" && disableFindings {
		m.markDisableFindings(swarmID)
	}
	if swarmID != "" {
		m.SetCoordinatorState(swarmID, StatusWorking, "planning...")
		extraTools = m.ToolsForMember(swarmID, "coordinator")
	} else {
		extraTools = []models.Tool{m.bootstrapSwarmTool(botID, sessionID, workDir)}
	}
	if isKickoff {
		promptExtra = buildCoordinatorKickoffPrompt(m.EffectiveConfig(swarmID))
	}
	return extraTools, promptExtra, swarmID
}

// ToolsForMember returns the 4 swarm tools bound to (swarmID, memberName).
func (m *Manager) ToolsForMember(swarmID, memberName string) []models.Tool {
	return []models.Tool{
		m.swarmTool(swarmID, memberName, "", "", ""),
		m.postMessageTool(swarmID, memberName),
		m.readBoardTool(swarmID, memberName),
		m.swarmWaitTool(swarmID, memberName),
	}
}

func (m *Manager) bootstrapSwarmTool(botID, sessionID, workDir string) models.Tool {
	return m.swarmTool("", "coordinator", botID, sessionID, workDir)
}

func strArg(args map[string]any, key string) string {
	v, _ := args[key].(string)
	return strings.TrimSpace(v)
}

func boolArg(args map[string]any, key string) bool {
	v, _ := args[key].(bool)
	return v
}

func int64Arg(args map[string]any, key string) int64 {
	switch v := args[key].(type) {
	case float64:
		return int64(v)
	case int:
		return int64(v)
	case int64:
		return v
	case json.Number:
		n, _ := v.Int64()
		return n
	default:
		return 0
	}
}

func strSliceArg(args map[string]any, key string) []string {
	raw, ok := args[key].([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}

func toolOK(call models.ToolCall, text string) models.ToolResult {
	return models.ToolResult{CallID: call.ID, ToolName: call.Name, Status: models.CallStatusCompleted, Content: text}
}

func toolErr(call models.ToolCall, err error) models.ToolResult {
	return models.ToolResult{CallID: call.ID, ToolName: call.Name, Status: models.CallStatusFailed, Error: err.Error()}
}

func (m *Manager) swarmTool(swarmID, caller, botID, coordSessionID, workDir string) models.Tool {
	actions := []string{"models", "status", "add", "model", "kill", "channel"}
	if caller == "coordinator" || caller == "user" {
		actions = []string{"title", "plan", "models", "status", "add", "model", "kill", "channel", "finish"}
	}
	return models.Tool{
		Name:        "swarm",
		Description: "Manage a multi-agent coding/review swarm. Actions: title, plan, models, status, add, model, kill, channel, finish (coordinator-only for title/plan/finish). Supports heterogeneous workers: driver='deepai' (in-process), 'claude', 'agy', 'codex', 'opencode', 'cursor' (or model='cli:<driver>'). Use workspace='share' for isolated git worktrees and permission='readonly' for reviewers.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action":     map[string]any{"type": "string", "enum": actions},
				"summary":    map[string]any{"type": "string", "description": "final summary for action='finish'"},
				"title":      map[string]any{"type": "string"},
				"name":       map[string]any{"type": "string"},
				"role":       map[string]any{"type": "string", "description": "worker | reviewer | narrator"},
				"driver":     map[string]any{"type": "string", "description": "deepai | claude | agy | codex | opencode | cursor"},
				"model":      map[string]any{"type": "string"},
				"permission": map[string]any{"type": "string", "description": "readonly | edit | full"},
				"workspace":  map[string]any{"type": "string", "description": "inherit | share | branch"},
				"brief":      map[string]any{"type": "string"},
				"channels":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"force":      map[string]any{"type": "boolean"},
				"op":         map[string]any{"type": "string", "description": "for channel action: create | subscribe | unsubscribe | archive | list"},
				"channel":    map[string]any{"type": "string"},
				"topic":      map[string]any{"type": "string"},
				"members":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"goal_title": map[string]any{"type": "string"},
				"goal_line":  map[string]any{"type": "string"},
				"tasks":      map[string]any{"type": "object"},
				"threads":    map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
			},
			"required": []string{"action"},
		},
		Handler: func(ctx context.Context, call models.ToolCall) (models.ToolResult, error) {
			action := strings.ToLower(strArg(call.Arguments, "action"))
			if action == "models" {
				var native []string
				if m.opts.Host != nil {
					native = m.opts.Host.NativeModels()
				}
				payload := map[string]any{
					"native_models": native,
					"cli_drivers":   AvailableCLIDrivers(),
				}
				raw, _ := json.MarshalIndent(payload, "", "  ")
				return toolOK(call, string(raw)), nil
			}
			activeID := swarmID
			if activeID == "" && coordSessionID != "" {
				activeID = m.SwarmIDForSession(coordSessionID)
			}
			ensure := func(title string) (string, error) {
				disable := findings.DisableFindingsFromContext(ctx)
				if activeID != "" {
					if disable {
						m.markDisableFindings(activeID)
					}
					return activeID, nil
				}
				st, err := m.EnsureSwarm(botID, coordSessionID, workDir, title, disable)
				if err != nil {
					return "", err
				}
				activeID = st.ID
				return activeID, nil
			}

			switch action {
			case "title":
				id, err := ensure(strArg(call.Arguments, "title"))
				if err != nil {
					return toolErr(call, err), nil
				}
				if err := m.SetTitleAs(id, caller, strArg(call.Arguments, "title")); err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, fmt.Sprintf("swarm %s titled %q", id, strArg(call.Arguments, "title"))), nil

			case "plan":
				id, err := ensure(strArg(call.Arguments, "goal_title"))
				if err != nil {
					return toolErr(call, err), nil
				}
				plan := Plan{Goal: PlanGoal{Title: strArg(call.Arguments, "goal_title"), Line: strArg(call.Arguments, "goal_line")}}
				if tm, ok := call.Arguments["tasks"].(map[string]any); ok {
					plan.Tasks = map[string]string{}
					for k, v := range tm {
						if s, ok := v.(string); ok {
							plan.Tasks[k] = s
						}
					}
				}
				if rawThreads, err := json.Marshal(call.Arguments["threads"]); err == nil && len(rawThreads) > 2 {
					_ = json.Unmarshal(rawThreads, &plan.Threads)
				}
				if err := m.SetPlanAs(id, caller, plan); err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, fmt.Sprintf("plan saved for swarm %s", id)), nil

			case "status":
				if activeID == "" {
					return toolOK(call, "No swarm active in this session yet."), nil
				}
				snap, err := m.GetSnapshot(activeID, 20, 0)
				if err != nil {
					return toolErr(call, err), nil
				}
				raw, _ := json.MarshalIndent(map[string]any{
					"id": snap.ID, "title": snap.Title, "status": snap.Status,
					"head_seq": snap.HeadSeq, "members": snap.Members, "alerts": snap.Alerts,
				}, "", "  ")
				return toolOK(call, string(raw)), nil

			case "add":
				id, err := ensure("")
				if err != nil {
					return toolErr(call, err), nil
				}
				mv, err := m.AddMember(ctx, id, AddMemberRequest{
					Name:          strArg(call.Arguments, "name"),
					Role:          strArg(call.Arguments, "role"),
					Driver:        strArg(call.Arguments, "driver"),
					Model:         strArg(call.Arguments, "model"),
					Permission:    strArg(call.Arguments, "permission"),
					WorkspaceMode: strArg(call.Arguments, "workspace"),
					Brief:         strArg(call.Arguments, "brief"),
					Channels:      strSliceArg(call.Arguments, "channels"),
					AddedBy:       caller,
				})
				if err != nil {
					return toolErr(call, err), nil
				}
				raw, _ := json.MarshalIndent(mv, "", "  ")
				return toolOK(call, "added member:\n"+string(raw)), nil

			case "model":
				if activeID == "" {
					return toolErr(call, ErrSwarmNotFound), nil
				}
				target := strArg(call.Arguments, "name")
				if target == "" {
					target = caller
				}
				mv, err := m.SwitchModelAs(activeID, caller, target, strArg(call.Arguments, "driver"), strArg(call.Arguments, "model"))
				if err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, fmt.Sprintf("%s switched to %s/%s", mv.Name, mv.Driver, mv.Model)), nil

			case "kill":
				if activeID == "" {
					return toolErr(call, ErrSwarmNotFound), nil
				}
				if err := m.KillMember(ctx, activeID, caller, strArg(call.Arguments, "name"), boolArg(call.Arguments, "force")); err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, fmt.Sprintf("killed %s", strArg(call.Arguments, "name"))), nil

			case "channel":
				id, err := ensure("")
				if err != nil {
					return toolErr(call, err), nil
				}
				out, err := m.ChannelOp(id, caller, strArg(call.Arguments, "op"), strArg(call.Arguments, "channel"), strArg(call.Arguments, "topic"), strSliceArg(call.Arguments, "members"))
				if err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, out), nil

			case "finish":
				if activeID == "" {
					return toolErr(call, ErrSwarmNotFound), nil
				}
				if err := m.FinishSwarmAs(activeID, caller, strArg(call.Arguments, "summary")); err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, fmt.Sprintf("swarm %s finished", activeID)), nil

			default:
				return toolErr(call, fmt.Errorf("unknown swarm action %q", action)), nil
			}
		},
	}
}

func (m *Manager) postMessageTool(swarmID, caller string) models.Tool {
	return models.Tool{
		Name:        "post_message",
		Description: "Post a message to the shared swarm board. Mention peers with @name (or @coordinator [done] when finished) so they wake up. Cite earlier posts by #seq.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"text":    map[string]any{"type": "string"},
				"channel": map[string]any{"type": "string", "description": "optional channel name (default: main)"},
			},
			"required": []string{"text"},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			msg, err := m.PostMessage(swarmID, caller, strArg(call.Arguments, "channel"), strArg(call.Arguments, "text"))
			if err != nil {
				return toolErr(call, err), nil
			}
			return toolOK(call, fmt.Sprintf("posted #%d [%s]", msg.Seq, ChannelOf(msg.Channel))), nil
		},
	}
}

func (m *Manager) readBoardTool(swarmID, caller string) models.Tool {
	return models.Tool{
		Name:         "read_board",
		Description:  "Read messages posted to the swarm board after sequence number since, and optionally include member status.",
		ParallelSafe: true,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"since":   map[string]any{"type": "integer"},
				"limit":   map[string]any{"type": "integer"},
				"channel": map[string]any{"type": "string"},
				"status":  map[string]any{"type": "boolean"},
			},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			since := int64Arg(call.Arguments, "since")
			limit := int(int64Arg(call.Arguments, "limit"))
			msgs, head, table, err := m.ReadBoard(swarmID, caller, since, limit, strArg(call.Arguments, "channel"))
			if err != nil {
				return toolErr(call, err), nil
			}
			var b strings.Builder
			if boolArg(call.Arguments, "status") {
				b.WriteString(table)
				b.WriteByte('\n')
			}
			fmt.Fprintf(&b, "head=#%d returned=%d\n", head, len(msgs))
			for _, msg := range msgs {
				fmt.Fprintf(&b, "#%d [%s] %s: %s\n", msg.Seq, ChannelOf(msg.Channel), msg.Agent, msg.Text)
			}
			return toolOK(call, b.String()), nil
		},
	}
}

func (m *Manager) swarmWaitTool(swarmID, caller string) models.Tool {
	return models.Tool{
		Name:        "swarm_wait",
		Description: "Park this agent with zero token cost until a new matching board message arrives after since. If matching messages already exist, returns them immediately.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"since":         map[string]any{"type": "integer"},
				"mentions_only": map[string]any{"type": "boolean"},
			},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			since := int64Arg(call.Arguments, "since")
			mentionsOnly := true
			if v, ok := call.Arguments["mentions_only"].(bool); ok {
				mentionsOnly = v
			}
			msgs, parked, err := m.CheckWait(swarmID, caller, since, mentionsOnly)
			if err != nil {
				return toolErr(call, err), nil
			}
			if !parked {
				var b strings.Builder
				fmt.Fprintf(&b, "new matching messages (%d):\n", len(msgs))
				for _, msg := range msgs {
					fmt.Fprintf(&b, "#%d [%s] %s: %s\n", msg.Seq, ChannelOf(msg.Channel), msg.Agent, msg.Text)
				}
				return toolOK(call, b.String()), nil
			}
			return models.ToolResult{
				CallID:    call.ID,
				ToolName:  call.Name,
				Status:    models.CallStatusCompleted,
				Content:   fmt.Sprintf("DONE (parked waiting for posts after #%d)", since),
				YieldTurn: true,
			}, nil
		},
	}
}
