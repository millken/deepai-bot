package wfsvc

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

// Tools returns the 6 native workflow tools for Chat, Schedule, and Swarm agents,
// confined to defaultWorkDir so agent calls cannot escape the session workspace.
func (m *Manager) Tools(defaultWorkDir string) []models.Tool {
	resolveWD := func(_ map[string]any) string {
		return defaultWorkDir
	}
	return []models.Tool{
		m.workflowListTool(resolveWD),
		m.workflowValidateTool(resolveWD),
		m.workflowRunTool(resolveWD),
		m.workflowStatusTool(resolveWD),
		m.workflowAuthorTool(resolveWD),
		m.workflowPromoteTool(resolveWD),
	}
}

func (m *Manager) workflowListTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:         "workflow_list",
		Description:  "List available .dwf.js workflows (project and global) with descriptions, declared arguments, and validation status.",
		Groups:       []string{"workflow"},
		ParallelSafe: true,
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			items, err := m.ListWorkflows(resolveWD(call.Arguments))
			if err != nil {
				return toolErr(call, err), nil
			}
			return toolJSON(call, map[string]any{"workflows": items}), nil
		},
	}
}

func (m *Manager) workflowValidateTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:         "workflow_validate",
		Description:  "Statically validate a .dwf.js workflow script by name/path or inline source without executing workflow(fn).",
		Groups:       []string{"workflow"},
		ParallelSafe: true,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"name":   map[string]any{"type": "string", "description": "Workflow name or path (optional when source is provided)."},
				"source": map[string]any{"type": "string", "description": "Inline .dwf.js source code to validate."},
			},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			rep, err := m.Validate(resolveWD(call.Arguments), strArg(call.Arguments, "name"), strArg(call.Arguments, "source"))
			out := map[string]any{
				"valid":  err == nil,
				"report": rep,
			}
			if err != nil {
				out["error"] = err.Error()
			}
			return toolJSON(call, out), nil
		},
	}
}

func (m *Manager) workflowRunTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:        "workflow_run",
		Description: "Start a .dwf.js workflow run. Set wait=true to block until completion and return the final summary and artifacts.",
		Groups:      []string{"workflow"},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"name":              map[string]any{"type": "string", "description": "Workflow name or path."},
				"args":              map[string]any{"type": "object", "description": "Optional key/value workflow arguments."},
				"dry_run":           map[string]any{"type": "boolean"},
				"concurrency":       map[string]any{"type": "integer"},
				"max_tokens_budget": map[string]any{"type": "integer"},
				"timeout_seconds":   map[string]any{"type": "integer"},
				"model":             map[string]any{"type": "string"},
				"wait":              map[string]any{"type": "boolean", "description": "If true, wait until the run finishes."},
			},
			"required": []string{"name"},
		},
		Handler: func(ctx context.Context, call models.ToolCall) (models.ToolResult, error) {
			view, err := m.StartRun(ctx, RunRequest{
				WorkDir:         resolveWD(call.Arguments),
				Name:            strArg(call.Arguments, "name"),
				Args:            stringMapArg(call.Arguments, "args"),
				DryRun:          boolArg(call.Arguments, "dry_run"),
				Concurrency:     int(int64Arg(call.Arguments, "concurrency")),
				MaxTokensBudget: int64Arg(call.Arguments, "max_tokens_budget"),
				TimeoutSeconds:  int(int64Arg(call.Arguments, "timeout_seconds")),
				Model:           strArg(call.Arguments, "model"),
				TriggerSource:   "agent",
				DisableFindings: findings.DisableFindingsFromContext(ctx),
			})
			if err != nil {
				return toolErr(call, err), nil
			}
			if boolArg(call.Arguments, "wait") {
				waited, werr := m.WaitRun(ctx, view.RunID)
				if werr != nil {
					return toolErr(call, werr), nil
				}
				return toolJSON(call, waited), nil
			}
			return toolJSON(call, view), nil
		},
	}
}

func (m *Manager) workflowStatusTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:         "workflow_status",
		Description:  "Inspect status, token usage, artifacts, and optionally recent events of a live or historical workflow run.",
		Groups:       []string{"workflow"},
		ParallelSafe: true,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"run_id":         map[string]any{"type": "string"},
				"include_events": map[string]any{"type": "boolean"},
			},
			"required": []string{"run_id"},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			wd := resolveWD(call.Arguments)
			runID := strArg(call.Arguments, "run_id")
			view, err := m.GetRun(runID, wd)
			if err != nil {
				return toolErr(call, err), nil
			}
			out := map[string]any{"run": view}
			if boolArg(call.Arguments, "include_events") {
				events, total, eerr := m.GetRunEvents(runID, wd, 0, 200)
				if eerr != nil {
					return toolErr(call, eerr), nil
				}
				out["events"] = events
				out["total_events"] = total
			}
			return toolJSON(call, out), nil
		},
	}
}

func (m *Manager) workflowAuthorTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:        "workflow_author",
		Description: "Probe the repository and author a validated .dwf.js workflow script under .deepai/workflows/.",
		Groups:      []string{"workflow"},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"goal":        map[string]any{"type": "string", "description": "Natural-language description of the workflow to create."},
				"output_path": map[string]any{"type": "string", "description": "Optional output path under .deepai/workflows/."},
				"model":       map[string]any{"type": "string"},
			},
			"required": []string{"goal"},
		},
		Handler: func(ctx context.Context, call models.ToolCall) (models.ToolResult, error) {
			res, err := m.Author(ctx, AuthorRequest{
				WorkDir:    resolveWD(call.Arguments),
				Goal:       strArg(call.Arguments, "goal"),
				OutputPath: strArg(call.Arguments, "output_path"),
				Model:      strArg(call.Arguments, "model"),
			})
			if err != nil {
				return toolErr(call, err), nil
			}
			return toolJSON(call, res), nil
		},
	}
}

func (m *Manager) workflowPromoteTool(resolveWD func(map[string]any) string) models.Tool {
	return models.Tool{
		Name:        "workflow_promote",
		Description: "Promote a validated project workflow (.deepai/workflows/*.dwf.js) to global (~/.deepai/workflows/) so all workspaces can share it.",
		Groups:      []string{"workflow"},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"name":        map[string]any{"type": "string", "description": "Project workflow name or path to promote."},
				"target_name": map[string]any{"type": "string", "description": "Optional target name in ~/.deepai/workflows/."},
				"overwrite":   map[string]any{"type": "boolean", "description": "Overwrite an existing global workflow with the same name."},
				"move":        map[string]any{"type": "boolean", "description": "Remove the project copy after promoting to global."},
			},
			"required": []string{"name"},
		},
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			res, err := m.PromoteToGlobal(PromoteRequest{
				WorkDir:    resolveWD(call.Arguments),
				Name:       strArg(call.Arguments, "name"),
				TargetName: strArg(call.Arguments, "target_name"),
				Overwrite:  boolArg(call.Arguments, "overwrite"),
				Move:       boolArg(call.Arguments, "move"),
			})
			if err != nil {
				return toolErr(call, err), nil
			}
			return toolJSON(call, res), nil
		},
	}
}

func toolJSON(call models.ToolCall, payload any) models.ToolResult {
	raw, _ := json.MarshalIndent(payload, "", "  ")
	return models.ToolResult{
		CallID:   call.ID,
		ToolName: call.Name,
		Status:   models.CallStatusCompleted,
		Content:  string(raw),
	}
}

func toolErr(call models.ToolCall, err error) models.ToolResult {
	return models.ToolResult{
		CallID:   call.ID,
		ToolName: call.Name,
		Status:   models.CallStatusFailed,
		Error:    err.Error(),
	}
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

func stringMapArg(args map[string]any, key string) map[string]string {
	raw, ok := args[key].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if v == nil {
			continue
		}
		out[k] = fmt.Sprint(v)
	}
	return out
}
