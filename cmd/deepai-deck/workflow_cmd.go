package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

func newWorkflowCmd() *cobra.Command {
	var addr string
	var workDir string
	var asJSON bool

	cmd := &cobra.Command{
		Use:   "workflow",
		Short: "List, validate, author, run, and watch workflows",
	}
	cmd.PersistentFlags().StringVar(&addr, "addr", "", "deepai-deck base URL (default: auto-detected)")
	cmd.PersistentFlags().StringVarP(&workDir, "workdir", "w", "", "Target project directory")
	cmd.PersistentFlags().BoolVar(&asJSON, "json", false, "Print raw JSON")

	cmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List discovered workflows in the workspace",
		RunE: func(_ *cobra.Command, _ []string) error {
			base := resolveCLIAppAddr(addr)
			u := base + "/v1/workflows"
			if workDir != "" {
				u += "?work_dir=" + url.QueryEscape(workDir)
			}
			resp, err := appAPIRequest(http.MethodGet, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var payload struct {
				Workflows []struct {
					Name            string `json:"name"`
					Source          string `json:"source"`
					Valid           bool   `json:"valid"`
					Description     string `json:"description"`
					ValidationError string `json:"validation_error"`
				} `json:"workflows"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				return err
			}
			if len(payload.Workflows) == 0 {
				fmt.Println("No workflows found.")
				return nil
			}
			for _, wf := range payload.Workflows {
				state := "ok"
				if !wf.Valid {
					state = "invalid"
				}
				desc := wf.Description
				if !wf.Valid && wf.ValidationError != "" {
					desc = wf.ValidationError
				}
				fmt.Printf("%-24s  %-8s  %-7s  %s\n", wf.Name, wf.Source, state, desc)
			}
			return nil
		},
	})

	var (
		runDryRun      bool
		runConcurrency int
		runBudget      int64
		runTimeout     time.Duration
		runModel       string
		runWatch       bool
	)
	runCmd := &cobra.Command{
		Use:   "run <name> [key=val ...]",
		Short: "Start a workflow run via HTTP API",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			wfArgs := map[string]string{}
			for _, kv := range args[1:] {
				k, v, ok := strings.Cut(kv, "=")
				if !ok || strings.TrimSpace(k) == "" {
					return fmt.Errorf("expected key=val argument, got %q", kv)
				}
				wfArgs[strings.TrimSpace(k)] = v
			}
			body := map[string]any{
				"work_dir":          workDir,
				"name":              args[0],
				"args":              wfArgs,
				"dry_run":           runDryRun,
				"concurrency":       runConcurrency,
				"max_tokens_budget": runBudget,
				"timeout_seconds":   int(runTimeout.Seconds()),
				"model":             runModel,
			}
			base := resolveCLIAppAddr(addr)
			tok := resolveCLIToken()
			resp, err := appAPIRequest(http.MethodPost, base+"/v1/workflows/run", tok, "", body)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			var rv struct {
				RunID   string `json:"run_id"`
				Name    string `json:"name"`
				Outcome string `json:"outcome"`
			}
			if err := json.Unmarshal(raw, &rv); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			if !runWatch {
				if asJSON {
					fmt.Println(string(raw))
					return nil
				}
				fmt.Printf("run_id:  %s\nname:    %s\noutcome: %s\n", rv.RunID, rv.Name, rv.Outcome)
				return nil
			}
			return watchWorkflowRun(c.Context(), base, tok, rv.RunID, true, asJSON)
		},
	}
	runCmd.Flags().BoolVar(&runDryRun, "dry-run", false, "Run workflow in dry-run mode")
	runCmd.Flags().IntVar(&runConcurrency, "concurrency", 4, "Max concurrent agent calls")
	runCmd.Flags().Int64Var(&runBudget, "budget", 0, "Max token budget (0 = unlimited)")
	runCmd.Flags().DurationVar(&runTimeout, "timeout", 0, "Run timeout (e.g. 5m)")
	runCmd.Flags().StringVarP(&runModel, "model", "m", "", "Model override")
	runCmd.Flags().BoolVar(&runWatch, "watch", false, "Stream live workflow events until finished")

	var runsLimit int
	runsCmd := &cobra.Command{
		Use:   "runs",
		Short: "List workflow runs",
		RunE: func(_ *cobra.Command, _ []string) error {
			base := resolveCLIAppAddr(addr)
			q := url.Values{}
			if workDir != "" {
				q.Set("work_dir", workDir)
			}
			if runsLimit > 0 {
				q.Set("limit", fmt.Sprintf("%d", runsLimit))
			}
			u := base + "/v1/workflows/runs"
			if qs := q.Encode(); qs != "" {
				u += "?" + qs
			}
			resp, err := appAPIRequest(http.MethodGet, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var payload struct {
				Runs []struct {
					RunID         string `json:"run_id"`
					Name          string `json:"name"`
					Outcome       string `json:"outcome"`
					TriggerSource string `json:"trigger_source"`
					TotalTokens   int64  `json:"total_tokens"`
					DurationMS    int64  `json:"duration_ms"`
				} `json:"runs"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				return err
			}
			if len(payload.Runs) == 0 {
				fmt.Println("No workflow runs found.")
				return nil
			}
			for _, r := range payload.Runs {
				fmt.Printf("%s  %-20s  %-10s  %-8s  tok=%-6d  %dms\n",
					r.RunID, r.Name, r.Outcome, r.TriggerSource, r.TotalTokens, r.DurationMS)
			}
			return nil
		},
	}
	runsCmd.Flags().IntVar(&runsLimit, "limit", 50, "Maximum runs to return")

	statusCmd := &cobra.Command{
		Use:   "status <run_id>",
		Short: "Show one workflow run",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			base := resolveCLIAppAddr(addr)
			u := base + "/v1/workflows/runs/" + url.PathEscape(args[0])
			if workDir != "" {
				u += "?work_dir=" + url.QueryEscape(workDir)
			}
			resp, err := appAPIRequest(http.MethodGet, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			fmt.Println(string(raw))
			return nil
		},
	}

	watchCmd := &cobra.Command{
		Use:   "watch <run_id>",
		Short: "Stream live events for a workflow run over SSE",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			return watchWorkflowRun(c.Context(), resolveCLIAppAddr(addr), resolveCLIToken(), args[0], false, asJSON)
		},
	}

	cancelCmd := &cobra.Command{
		Use:   "cancel <run_id>",
		Short: "Cancel a running workflow",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			base := resolveCLIAppAddr(addr)
			u := base + "/v1/workflows/runs/" + url.PathEscape(args[0]) + "/cancel"
			resp, err := appAPIRequest(http.MethodPost, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			fmt.Printf("Cancelled %s\n", args[0])
			return nil
		},
	}

	validateCmd := &cobra.Command{
		Use:   "validate <name-or-path>",
		Short: "Statically validate a workflow script",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			body := map[string]any{
				"work_dir": workDir,
				"name":     args[0],
			}
			if data, err := os.ReadFile(args[0]); err == nil {
				body["source_code"] = string(data)
			}
			base := resolveCLIAppAddr(addr)
			resp, err := appAPIRequest(http.MethodPost, base+"/v1/workflows/validate", resolveCLIToken(), "", body)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var rep struct {
				Valid   bool     `json:"valid"`
				Schemas []string `json:"schemas"`
				Agents  []string `json:"agents"`
				Boards  []string `json:"boards"`
				Errors  []string `json:"errors"`
			}
			if err := json.Unmarshal(raw, &rep); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			if rep.Valid {
				fmt.Printf("VALID  schemas=%d agents=%d boards=%d\n", len(rep.Schemas), len(rep.Agents), len(rep.Boards))
				return nil
			}
			for _, e := range rep.Errors {
				fmt.Fprintf(os.Stderr, "error: %s\n", e)
			}
			return fmt.Errorf("workflow %q failed validation", args[0])
		},
	}

	var (
		authorOutput string
		authorModel  string
	)
	authorCmd := &cobra.Command{
		Use:   "author <goal...>",
		Short: "Author a new workflow script using AI",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			body := map[string]any{
				"work_dir":    workDir,
				"goal":        strings.Join(args, " "),
				"output_path": authorOutput,
				"model":       authorModel,
			}
			base := resolveCLIAppAddr(addr)
			resp, err := appAPIRequestWithTimeout(http.MethodPost, base+"/v1/workflows/author", resolveCLIToken(), "", body, 12*time.Minute)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var out struct {
				OutputPath string `json:"output_path"`
				Response   string `json:"response"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			if out.OutputPath != "" {
				fmt.Printf("output_path: %s\n", out.OutputPath)
			}
			if out.Response != "" {
				fmt.Println(out.Response)
			}
			return nil
		},
	}
	authorCmd.Flags().StringVarP(&authorOutput, "output", "o", "", "Output workflow path")
	authorCmd.Flags().StringVarP(&authorModel, "model", "m", "", "Model override")

	var (
		promoteAs        string
		promoteMove      bool
		promoteOverwrite bool
	)
	promoteCmd := &cobra.Command{
		Use:   "promote <name>",
		Short: "Promote a project workflow to global (~/.deepai/workflows)",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			body := map[string]any{
				"work_dir":    workDir,
				"name":        args[0],
				"target_name": promoteAs,
				"overwrite":   promoteOverwrite,
				"move":        promoteMove,
			}
			base := resolveCLIAppAddr(addr)
			resp, err := appAPIRequest(http.MethodPost, base+"/v1/workflows/promote", resolveCLIToken(), "", body)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var out struct {
				Name   string `json:"name"`
				Source string `json:"source"`
				Path   string `json:"path"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			fmt.Printf("promoted: %s\nscope:    %s\npath:     %s\n", out.Name, out.Source, out.Path)
			return nil
		},
	}
	promoteCmd.Flags().StringVar(&promoteAs, "as", "", "Optional target name in global workflows")
	promoteCmd.Flags().BoolVar(&promoteMove, "move", false, "Remove the project workflow after promoting")
	promoteCmd.Flags().BoolVar(&promoteOverwrite, "overwrite", false, "Overwrite existing global workflow with the same name")

	var (
		deleteScope  string
		deleteGlobal bool
	)
	deleteCmd := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a project or global workflow script",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			scope := deleteScope
			if deleteGlobal {
				scope = "global"
			}
			if scope == "" {
				scope = "project"
			}
			q := url.Values{}
			q.Set("name", args[0])
			q.Set("scope", scope)
			if workDir != "" {
				q.Set("work_dir", workDir)
			}
			u := resolveCLIAppAddr(addr) + "/v1/workflows/script?" + q.Encode()
			resp, err := appAPIRequest(http.MethodDelete, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 400 {
				raw, _ := io.ReadAll(resp.Body)
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Printf("{\"ok\":true,\"name\":%q,\"scope\":%q}\n", args[0], scope)
				return nil
			}
			fmt.Printf("Deleted %s workflow %s\n", scope, args[0])
			return nil
		},
	}
	deleteCmd.Flags().StringVar(&deleteScope, "scope", "project", "Workflow scope (project|global)")
	deleteCmd.Flags().BoolVar(&deleteGlobal, "global", false, "Delete from global workflows (~/.deepai/workflows)")

	rmRunCmd := &cobra.Command{
		Use:     "rm-run <run_id>",
		Aliases: []string{"delete-run"},
		Short:   "Delete a finished workflow run and its artifacts",
		Args:    cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			u := resolveCLIAppAddr(addr) + "/v1/workflows/runs/" + url.PathEscape(args[0])
			if workDir != "" {
				u += "?work_dir=" + url.QueryEscape(workDir)
			}
			resp, err := appAPIRequest(http.MethodDelete, u, resolveCLIToken(), "", nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 400 {
				raw, _ := io.ReadAll(resp.Body)
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Printf("{\"ok\":true,\"run_id\":%q}\n", args[0])
				return nil
			}
			fmt.Printf("Deleted workflow run %s\n", args[0])
			return nil
		},
	}

	var (
		cleanOlderThanHours int
		cleanDryRun         bool
	)
	cleanCmd := &cobra.Command{
		Use:   "clean",
		Short: "Clean old workflow run artifacts and finished worktrees",
		RunE: func(_ *cobra.Command, _ []string) error {
			body := map[string]any{
				"work_dir":         workDir,
				"older_than_hours": cleanOlderThanHours,
				"dry_run":          cleanDryRun,
			}
			u := resolveCLIAppAddr(addr) + "/v1/workflows/clean"
			resp, err := appAPIRequest(http.MethodPost, u, resolveCLIToken(), "", body)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 {
				return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			}
			if asJSON {
				fmt.Println(string(raw))
				return nil
			}
			var out struct {
				RemovedRuns      []string `json:"removed_runs"`
				RemovedWorktrees []string `json:"removed_worktrees"`
				Skipped          []any    `json:"skipped"`
				FreedBytes       int64    `json:"freed_bytes"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			prefix := "Cleaned"
			if cleanDryRun {
				prefix = "Would clean"
			}
			fmt.Printf("%s: runs=%d worktrees=%d skipped=%d freed_bytes=%d\n",
				prefix, len(out.RemovedRuns), len(out.RemovedWorktrees), len(out.Skipped), out.FreedBytes)
			return nil
		},
	}
	cleanCmd.Flags().IntVar(&cleanOlderThanHours, "older-than-hours", 168, "Remove runs older than this many hours")
	cleanCmd.Flags().BoolVar(&cleanDryRun, "dry-run", false, "Preview cleanup without deleting files")

	cmd.AddCommand(runCmd, runsCmd, statusCmd, watchCmd, cancelCmd, validateCmd, authorCmd, promoteCmd, deleteCmd, rmRunCmd, cleanCmd)
	return cmd
}

func watchWorkflowRun(ctx context.Context, base, tok, runID string, stopOnFinish, asJSON bool) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/events", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		var evt struct {
			Type     string         `json:"type"`
			Workflow map[string]any `json:"workflow"`
		}
		if json.Unmarshal([]byte(data), &evt) != nil {
			continue
		}
		if !strings.HasPrefix(evt.Type, "workflow_") {
			continue
		}
		if rid, _ := evt.Workflow["run_id"].(string); rid != runID {
			continue
		}
		if asJSON {
			fmt.Println(data)
		} else {
			printWorkflowSSEEvent(evt.Type, evt.Workflow)
		}
		if stopOnFinish && evt.Type == "workflow_run_finished" {
			return nil
		}
	}
	return sc.Err()
}

func printWorkflowSSEEvent(evtType string, payload map[string]any) {
	switch evtType {
	case "workflow_run_started":
		fmt.Printf("[started] %s (%s)\n", payload["run_id"], payload["name"])
	case "workflow_run_finished":
		fmt.Printf("[finished] %s outcome=%v duration=%vms tokens=%v\n",
			payload["run_id"], payload["outcome"], payload["duration_ms"], payload["total_tokens"])
	default:
		if ev, ok := payload["event"].(map[string]any); ok {
			fmt.Printf("[%v] phase=%v %v\n", ev["type"], ev["phase"], ev["message"])
			return
		}
		fmt.Printf("[%s] %v\n", evtType, payload["phase"])
	}
}
