package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

// CoordinatorKickoffPrompt is injected when the user kicks off a /swarm task.
const CoordinatorKickoffPrompt = `You are the swarm coordinator.
Your hands are the swarm tools: swarm (title, plan, models, status, add, model, resume, kill, channel, finish), post_message, read_board, and swarm_wait.
1. Design a task-adaptive agent topology instead of a fixed roster:
   - Architecture, trade-off analysis, or ambiguous root-cause diagnosis: spawn 2–3 distinct-angle specialists (e.g. role="architect", "skeptic", "security-critic" with permission="readonly") to debate and converge on the board before or alongside implementation.
   - Single or multi-module coding / refactoring: spawn non-overlapping authors with workspace="share" (use tasks=[...] to shard across modules in one call, or fork="coordinator" to seed from your exploration) paired with independent readonly reviewers/verifiers (e.g. role="reviewer", "regression-verifier").
   - Call swarm{action:"models"} first if you need to inspect available native models and local CLI drivers (claude, agy, codex, opencode, cursor).
2. Avoid heavy solo coding inline: do at most 1–2 quick orientation calls (e.g. code_map or glob) if needed, set swarm{action:"title", title:"..."} and swarm{action:"plan", goal_title:"...", goal_line:"...", tasks:{...}, threads:[...]}, then dispatch agents.
3. Wire direct multi-round peer discussion and review-fix loops in every brief:
   - In coding worker briefs, name their designated reviewer/peer (@<reviewer>) and require committing verified edits on their branch (git add && git commit) before handing off to @<reviewer> — NOT reporting [done] to @coordinator on an unreviewed first draft.
   - In reviewer/critic briefs, require rigorous checking of correctness, concurrency, edge cases, and tests — bouncing actionable file:line defects directly back to @<author> across rounds until resolved, and only posting @coordinator [verified] once clean.
4. Once initial agents are briefed, summarize the swarm setup concisely and end your turn — agents run concurrently and wake you automatically via @coordinator.
5. If a CLI driver fails with an auth or quota error, do NOT retry the same broken driver — switch via swarm{action:"model", name:"...", driver:"deepai|agy|..."} and wake it to continue.
6. Before calling swarm{action:"finish", summary:"..."}, confirm peer review convergence on the board, merge/cherry-pick accepted worker branches (swarm/<id>/<member>) into main work_dir, run targeted build/tests to verify integration, and then finish.`

const coordinatorActivePromptTemplate = `You are coordinating active swarm %s.
1. Multi-round convergence check: call read_board to inspect new posts. If reviewers/critics raised unresolved issues, peers disagree, or a turn errored, drive the next round via post_message (@<member>), dynamically add a specialist via swarm{action:"add"}, switch broken drivers via swarm{action:"model"}, or extend paused turn budgets via swarm{action:"resume", name:"..."}. Do NOT finish on an unverified draft.
2. Integration & landing gate: before calling swarm{action:"finish", summary:"..."}, merge or cherry-pick every accepted isolated worker branch (swarm/<id>/<member>) into main work_dir, resolve any conflicts, and run targeted build/tests in work_dir. Unmerged worktrees block finish unless force=true is explicitly passed to discard them.`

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

func formatConfiguredRoleDefaults(cfg SwarmConfig) string {
	var lines []string
	if s := formatRoleDefault(cfg.Coding); s != "" {
		lines = append(lines, "- coding (role=worker): "+s)
	}
	if s := formatRoleDefault(cfg.Review); s != "" {
		lines = append(lines, "- review (role=reviewer): "+s)
	}
	if len(lines) == 0 {
		return ""
	}
	return "\n\nConfigured role defaults (use unless the user overrides in this task):\n" + strings.Join(lines, "\n")
}

func buildCoordinatorKickoffPrompt(cfg SwarmConfig) string {
	return CoordinatorKickoffPrompt + formatConfiguredRoleDefaults(cfg)
}

func buildCoordinatorActivePrompt(swarmID string, cfg SwarmConfig) string {
	return fmt.Sprintf(coordinatorActivePromptTemplate, swarmID) + formatConfiguredRoleDefaults(cfg)
}

// SessionTurnHook returns the tools and prompt instructions to attach to a bot
// session's turn. Used by bot.Manager right before calling conv.RunTurn.
func (m *Manager) SessionTurnHook(botID, sessionID, workDir, userContent string, disableFindings bool) (extraTools []models.Tool, promptExtra string, swarmID string) {
	swarmID = m.SwarmIDForSession(sessionID)
	trimmed := strings.TrimSpace(userContent)
	lower := strings.ToLower(trimmed)
	isKickoff := strings.HasPrefix(lower, "/swarm ") || lower == "/swarm"
	if isKickoff && sessionID != "" {
		if st, err := m.ensureSwarm(botID, sessionID, workDir, kickoffSwarmTitle(trimmed), disableFindings, true); err == nil {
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
	} else if swarmID != "" && m.IsSwarmActive(swarmID) {
		promptExtra = buildCoordinatorActivePrompt(swarmID, m.EffectiveConfig(swarmID))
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
		actions = []string{"title", "plan", "models", "status", "add", "model", "resume", "kill", "channel", "finish"}
	}
	return models.Tool{
		Name:        "swarm",
		Description: "Manage a dynamic multi-agent coding, debate, and review swarm. Actions: title, plan, models, status, add, model, resume, kill, channel, finish (coordinator-only for title/plan/resume/finish). Spawn bespoke roles per task (e.g. architect, coder, security-critic, verifier), shard work with tasks=[...] or n=K, fork context via fork='coordinator'|<member>, isolate coding in workspace='share' git worktrees, and use permission='readonly' for reviewers/critics.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action":     map[string]any{"type": "string", "enum": actions},
				"summary":    map[string]any{"type": "string", "description": "final summary for action='finish'"},
				"title":      map[string]any{"type": "string"},
				"name":       map[string]any{"type": "string", "description": "member name (or base name when tasks or n > 1; or 'all' for resume)"},
				"role":       map[string]any{"type": "string", "description": "dynamic role e.g. worker | coder | reviewer | architect | security-critic | verifier | narrator"},
				"driver":     map[string]any{"type": "string", "description": "deepai | claude | agy | codex | opencode | cursor"},
				"model":      map[string]any{"type": "string"},
				"permission": map[string]any{"type": "string", "description": "readonly | edit | full"},
				"workspace":  map[string]any{"type": "string", "description": "inherit | share | branch"},
				"brief":      map[string]any{"type": "string", "description": "member assignment (or optional wakeup message on resume)"},
				"fork":       map[string]any{"type": "string", "description": "optional 'coordinator' or existing member name to fork context from on add"},
				"n":          map[string]any{"type": "integer", "description": "optional number of homogeneous copies (<name>-1..<name>-n) on add"},
				"slice_tasks": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "optional per-worker slice targets (<name>-1..<name>-k) for sharded add",
				},
				"channels":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"force":      map[string]any{"type": "boolean", "description": "force kill or force finish with unmerged worktrees"},
				"op":         map[string]any{"type": "string", "description": "for channel action: create | subscribe | unsubscribe | archive | list"},
				"channel":    map[string]any{"type": "string"},
				"topic":      map[string]any{"type": "string"},
				"members":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"goal_title": map[string]any{"type": "string"},
				"goal_line":  map[string]any{"type": "string"},
				"tasks":      map[string]any{"description": "object map for action='plan', or string array of per-worker slices for action='add'"},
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
				slicesArg := strSliceArg(call.Arguments, "tasks")
				if len(slicesArg) == 0 {
					slicesArg = strSliceArg(call.Arguments, "slice_tasks")
				}
				views, err := m.AddMembers(ctx, id, AddMemberRequest{
					Name:          strArg(call.Arguments, "name"),
					Role:          strArg(call.Arguments, "role"),
					Driver:        strArg(call.Arguments, "driver"),
					Model:         strArg(call.Arguments, "model"),
					Permission:    strArg(call.Arguments, "permission"),
					WorkspaceMode: strArg(call.Arguments, "workspace"),
					Brief:         strArg(call.Arguments, "brief"),
					Fork:          strArg(call.Arguments, "fork"),
					Tasks:         slicesArg,
					Count:         int(int64Arg(call.Arguments, "n")),
					Channels:      strSliceArg(call.Arguments, "channels"),
					AddedBy:       caller,
				})
				if err != nil {
					return toolErr(call, err), nil
				}
				if len(views) == 1 {
					raw, _ := json.MarshalIndent(views[0], "", "  ")
					return toolOK(call, "added member:\n"+string(raw)), nil
				}
				raw, _ := json.MarshalIndent(views, "", "  ")
				return toolOK(call, fmt.Sprintf("added %d members:\n%s", len(views), string(raw))), nil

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

			case "resume":
				if activeID == "" {
					return toolErr(call, ErrSwarmNotFound), nil
				}
				out, err := m.ResumeMemberAs(activeID, caller, strArg(call.Arguments, "name"), strArg(call.Arguments, "brief"))
				if err != nil {
					return toolErr(call, err), nil
				}
				return toolOK(call, out), nil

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
				if err := m.FinishSwarmWithForce(ctx, activeID, caller, strArg(call.Arguments, "summary"), boolArg(call.Arguments, "force")); err != nil {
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
		Description: "Post a message to the shared swarm board. Mention peers with @name to trigger multi-round discussion/review (or @coordinator [done]/[verified] once peer review converges). Cite earlier posts by #seq.",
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
