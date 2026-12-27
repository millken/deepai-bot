package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/millken/deepai-deck/internal/bot"
	"github.com/millken/deepai-deck/internal/findings"
	"github.com/spf13/cobra"
)

func openOfflineFindingsSecrets() (findings.SecretEnumerator, func(), error) {
	if _, err := os.Stat(deckDB()); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, func() {}, nil
		}
		return nil, nil, fmt.Errorf("stat app db for secret scrubbing: %w", err)
	}
	bots, secrets, cleanup, err := openBotSecretStores()
	if err != nil {
		return nil, nil, fmt.Errorf("open bot secret store for scrubbing: %w", err)
	}
	return bot.NewFindingsSecretEnumerator(secrets).WithBots(bots), cleanup, nil
}

func findingsDBPath() string {
	return filepath.Join(deckHome(), "findings.db")
}

func findingsDaemonBase(flagAddr string) string {
	if a := strings.TrimSpace(flagAddr); a != "" {
		return strings.TrimRight(a, "/")
	}
	if st, err := runningStateFor(""); err == nil && st.Addr != "" {
		return "http://" + displayAddr(st.Addr)
	}
	return ""
}

func findingsAPIJSON(method, fullURL string, body any, dst any) ([]byte, error) {
	resp, err := appAPIRequest(method, fullURL, resolveCLIToken(), "", body)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return raw, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if dst != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, dst); err != nil {
			return raw, fmt.Errorf("decode response: %w", err)
		}
	}
	return raw, nil
}

func newFindingsCmd() *cobra.Command {
	var addr string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "findings",
		Short: "Inspect and act on the project findings pool",
	}
	cmd.PersistentFlags().StringVar(&addr, "addr", "", "deepai-deck base URL (default: auto-detected daemon, else local findings.db)")
	cmd.PersistentFlags().BoolVar(&asJSON, "json", false, "Print raw JSON")

	cmd.AddCommand(
		newFindingsStatusCmd(&addr, &asJSON),
		newFindingsListCmd(&addr, &asJSON),
		newFindingsAddCmd(&addr, &asJSON),
		newFindingsFixCmd(&addr, &asJSON),
		newFindingsResolveCmd(&addr, &asJSON),
		newFindingsDismissCmd(&addr, &asJSON),
		newFindingsTriageCmd(&addr, &asJSON),
		newFindingsExportInvariantsCmd(),
	)
	return cmd
}

func newFindingsStatusCmd(addr *string, asJSON *bool) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Summarize open findings and adoption rates per project",
		RunE: func(c *cobra.Command, _ []string) error {
			var projects []findings.ProjectSummary
			if base := findingsDaemonBase(*addr); base != "" {
				var out struct {
					Projects []findings.ProjectSummary `json:"projects"`
				}
				if _, err := findingsAPIJSON(http.MethodGet, base+"/v1/findings/projects", nil, &out); err != nil {
					return err
				}
				projects = out.Projects
			} else {
				st, err := findings.OpenStore(findingsDBPath(), deckHome())
				if err != nil {
					return err
				}
				defer st.Close()
				projects, err = st.ListProjects(c.Context())
				if err != nil {
					return err
				}
			}
			if projects == nil {
				projects = []findings.ProjectSummary{}
			}
			if *asJSON {
				return writePrettyJSON(c.OutOrStdout(), map[string]any{"projects": projects})
			}
			if len(projects) == 0 {
				fmt.Fprintln(c.OutOrStdout(), "No findings projects recorded.")
				return nil
			}
			for _, p := range projects {
				adopted := p.ActionCounts[findings.ActionTypeSwarm] +
					p.ActionCounts[findings.ActionTypeIssue] +
					p.ActionCounts[findings.ActionTypeSkill] +
					p.ActionCounts[findings.ActionTypeResolved]
				dismissed := p.ActionCounts[findings.ActionTypeDismissed]
				rate := "-"
				if total := adopted + dismissed; total > 0 {
					rate = fmt.Sprintf("%.0f%% (%d/%d)", float64(adopted)*100/float64(total), adopted, total)
				}
				fmt.Fprintf(c.OutOrStdout(), "%-20s  open=%-3d  adopted=%s  swarm=%d issue=%d skill=%d resolved=%d dismissed=%d  %s\n",
					p.DisplayName, p.OpenCount, rate,
					p.ActionCounts[findings.ActionTypeSwarm],
					p.ActionCounts[findings.ActionTypeIssue],
					p.ActionCounts[findings.ActionTypeSkill],
					p.ActionCounts[findings.ActionTypeResolved],
					dismissed,
					p.CanonDir)
			}
			return nil
		},
	}
}

func newFindingsListCmd(addr *string, asJSON *bool) *cobra.Command {
	var workDir string
	var showAll bool
	var limit int
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List findings for a project or across all projects",
		RunE: func(c *cobra.Command, _ []string) error {
			status := findings.StatusOpen
			if showAll {
				status = "all"
			}
			var items []findings.Finding
			if base := findingsDaemonBase(*addr); base != "" {
				q := url.Values{}
				q.Set("status", status)
				if limit > 0 {
					q.Set("limit", strconv.Itoa(limit))
				}
				if strings.TrimSpace(workDir) != "" {
					q.Set("work_dir", workDir)
				}
				var out struct {
					Findings []findings.Finding `json:"findings"`
				}
				if _, err := findingsAPIJSON(http.MethodGet, base+"/v1/findings?"+q.Encode(), nil, &out); err != nil {
					return err
				}
				items = out.Findings
			} else {
				st, err := findings.OpenStore(findingsDBPath(), deckHome())
				if err != nil {
					return err
				}
				defer st.Close()
				items, err = st.ListFindings(c.Context(), findings.ListOptions{
					WorkDir: workDir,
					Status:  status,
					Limit:   limit,
				})
				if err != nil {
					return err
				}
			}
			if items == nil {
				items = []findings.Finding{}
			}
			if *asJSON {
				return writePrettyJSON(c.OutOrStdout(), map[string]any{"findings": items})
			}
			if len(items) == 0 {
				fmt.Fprintln(c.OutOrStdout(), "No findings found.")
				return nil
			}
			for _, f := range items {
				fmt.Fprintf(c.OutOrStdout(), "%s  %-9s  %-11s  %-15s  x%-2d  %s\n",
					f.ID, f.Status, f.Source, f.Axis, max(f.OccurrenceCount, 1), f.Title)
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&workDir, "workdir", "w", "", "Filter by project directory")
	cmd.Flags().BoolVar(&showAll, "all", false, "Include non-open findings")
	cmd.Flags().IntVar(&limit, "limit", 100, "Max findings to return")
	return cmd
}

func newFindingsAddCmd(addr *string, asJSON *bool) *cobra.Command {
	var (
		workDir    string
		title      string
		axis       string
		targetHint string
		severity   string
		files      []string
	)
	cmd := &cobra.Command{
		Use:   "add <text>",
		Short: "Manually add a note to a project's findings pool",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			dir := strings.TrimSpace(workDir)
			if dir == "" {
				var err error
				dir, err = os.Getwd()
				if err != nil {
					return err
				}
			}
			req := findings.ManualNoteRequest{
				WorkDir:    dir,
				Title:      title,
				Note:       strings.Join(args, " "),
				Files:      files,
				Axis:       axis,
				TargetHint: targetHint,
				Severity:   severity,
			}
			var created findings.Finding
			if base := findingsDaemonBase(*addr); base != "" {
				if _, err := findingsAPIJSON(http.MethodPost, base+"/v1/findings", req, &created); err != nil {
					return err
				}
			} else {
				secEnum, cleanup, err := openOfflineFindingsSecrets()
				if err != nil {
					return err
				}
				defer cleanup()
				svc, err := findings.NewService(findings.Config{
					DBPath:          findingsDBPath(),
					AppHome:         deckHome(),
					Secrets:         secEnum,
					DisableObserver: true,
				})
				if err != nil {
					return err
				}
				defer svc.Close(c.Context())
				created, err = svc.AddManualNote(c.Context(), req)
				if err != nil {
					return err
				}
			}
			if *asJSON {
				return writePrettyJSON(c.OutOrStdout(), created)
			}
			fmt.Fprintf(c.OutOrStdout(), "%s  %s\n", created.ID, created.Title)
			return nil
		},
	}
	cmd.Flags().StringVarP(&workDir, "workdir", "w", "", "Target project directory (default: cwd)")
	cmd.Flags().StringVar(&title, "title", "", "Optional short title")
	cmd.Flags().StringVar(&axis, "axis", "", "Axis: project_domain | agent_invariant")
	cmd.Flags().StringVar(&targetHint, "hint", "", "Target hint: code_or_issue | project_skill | workflow_guard | global_harness")
	cmd.Flags().StringVar(&severity, "severity", "", "Severity: low | medium | high")
	cmd.Flags().StringSliceVar(&files, "file", nil, "Relevant file coordinate (repeatable)")
	return cmd
}

func newFindingsFixCmd(addr *string, asJSON *bool) *cobra.Command {
	var (
		action    string
		overwrite bool
		preview   bool
		skillName string
		title     string
		body      string
		desc      string
		content   string
	)
	cmd := &cobra.Command{
		Use:   "fix <id>",
		Short: "Run a one-click finding action (swarm, issue, or skill)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			id := args[0]
			act := strings.ToLower(strings.TrimSpace(action))
			if act != findings.ActionTypeSwarm && act != findings.ActionTypeIssue && act != findings.ActionTypeSkill {
				return errors.New("--action must be one of: swarm, issue, skill")
			}

			var reqBody any
			switch act {
			case findings.ActionTypeSwarm:
				reqBody = map[string]any{}
			case findings.ActionTypeIssue:
				reqBody = findings.IssueActionRequest{Preview: preview, Title: title, Body: body}
			case findings.ActionTypeSkill:
				reqBody = findings.SkillActionRequest{
					Preview:     preview,
					Name:        cmp.Or(strings.TrimSpace(skillName), strings.ToLower(id)),
					Description: desc,
					Content:     content,
					Overwrite:   overwrite,
				}
			}

			var res findings.ActionResult
			if base := findingsDaemonBase(*addr); base != "" {
				endpoint := fmt.Sprintf("%s/v1/findings/%s/actions/%s", base, url.PathEscape(id), act)
				if _, err := findingsAPIJSON(http.MethodPost, endpoint, reqBody, &res); err != nil {
					return err
				}
			} else {
				switch act {
				case findings.ActionTypeSwarm:
					return errors.New("fix --action swarm requires a running deepai-deck daemon")
				case findings.ActionTypeSkill:
					return errors.New("fix --action skill requires a running deepai-deck daemon (for bot secret validation)")
				case findings.ActionTypeIssue:
					secEnum, cleanup, err := openOfflineFindingsSecrets()
					if err != nil {
						return err
					}
					defer cleanup()
					svc, err := findings.NewService(findings.Config{
						DBPath:          findingsDBPath(),
						AppHome:         deckHome(),
						Secrets:         secEnum,
						DisableObserver: true,
					})
					if err != nil {
						return err
					}
					defer svc.Close(c.Context())
					res, err = svc.ActionIssue(c.Context(), id, findings.IssueActionRequest{
						Preview: preview,
						Title:   title,
						Body:    body,
					})
					if err != nil {
						return err
					}
				}
			}

			if *asJSON {
				return writePrettyJSON(c.OutOrStdout(), res)
			}
			switch {
			case res.Preview && act == findings.ActionTypeIssue:
				fmt.Fprintf(c.OutOrStdout(), "Title: %s\n\n%s\n", res.Title, res.Body)
				if len(res.SimilarIssues) > 0 {
					fmt.Fprintln(c.OutOrStdout(), "\nSimilar open issues:")
					for _, iss := range res.SimilarIssues {
						fmt.Fprintf(c.OutOrStdout(), "  #%d %s (%s)\n", iss.Number, iss.Title, iss.URL)
					}
				}
			case res.Preview && act == findings.ActionTypeSkill:
				fmt.Fprintf(c.OutOrStdout(), "Path: %s\n\n%s\n", res.SkillPath, res.Content)
			case res.Ref.SwarmID != "":
				fmt.Fprintf(c.OutOrStdout(), "swarm_id:   %s\nsession_id: %s\n", res.Ref.SwarmID, res.Ref.SessionID)
			case res.Ref.IssueURL != "":
				fmt.Fprintf(c.OutOrStdout(), "issue_url: %s\n", res.Ref.IssueURL)
			case res.Ref.SkillPath != "":
				fmt.Fprintf(c.OutOrStdout(), "skill_path: %s\n", res.Ref.SkillPath)
			default:
				fmt.Fprintf(c.OutOrStdout(), "%s  %s\n", res.Finding.ID, res.Finding.Status)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&action, "action", "", "Action to execute: swarm | issue | skill")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "Overwrite an existing SKILL.md")
	cmd.Flags().BoolVar(&preview, "preview", false, "Preview issue or skill draft without claiming/writing")
	cmd.Flags().StringVar(&skillName, "name", "", "Skill slug for --action skill")
	cmd.Flags().StringVar(&title, "title", "", "Optional issue title override")
	cmd.Flags().StringVar(&body, "body", "", "Optional issue body override")
	cmd.Flags().StringVar(&desc, "description", "", "Optional skill description override")
	cmd.Flags().StringVar(&content, "content", "", "Optional skill body override")
	return cmd
}

func newFindingsResolveCmd(addr *string, asJSON *bool) *cobra.Command {
	return &cobra.Command{
		Use:   "resolve <id>",
		Short: "Mark a finding as resolved",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			return updateFindingStatusCLI(c, *addr, *asJSON, args[0], findings.StatusResolved, "")
		},
	}
}

func newFindingsDismissCmd(addr *string, asJSON *bool) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "dismiss <id>",
		Short: "Dismiss a finding with an optional reason",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			return updateFindingStatusCLI(c, *addr, *asJSON, args[0], findings.StatusDismissed, reason)
		},
	}
	cmd.Flags().StringVar(&reason, "reason", "", "Optional dismissal reason")
	return cmd
}

func updateFindingStatusCLI(c *cobra.Command, addr string, asJSON bool, id, status, reason string) error {
	var updated findings.Finding
	if base := findingsDaemonBase(addr); base != "" {
		payload := map[string]string{"status": status}
		if reason != "" {
			payload["dismiss_reason"] = reason
		}
		if _, err := findingsAPIJSON(http.MethodPatch, base+"/v1/findings/"+url.PathEscape(id), payload, &updated); err != nil {
			return err
		}
	} else {
		svc, err := findings.NewService(findings.Config{
			DBPath:          findingsDBPath(),
			AppHome:         deckHome(),
			DisableObserver: true,
		})
		if err != nil {
			return err
		}
		defer svc.Close(c.Context())
		updated, err = svc.UpdateFindingStatus(c.Context(), id, status, reason)
		if err != nil {
			return err
		}
	}
	if asJSON {
		return writePrettyJSON(c.OutOrStdout(), updated)
	}
	fmt.Fprintf(c.OutOrStdout(), "%s  %s\n", updated.ID, updated.Status)
	return nil
}

func newFindingsTriageCmd(addr *string, asJSON *bool) *cobra.Command {
	var (
		workDir string
		dryRun  bool
		force   bool
	)
	cmd := &cobra.Command{
		Use:   "triage",
		Short: "Run Phase 2 batch triage over a project's findings",
		RunE: func(c *cobra.Command, _ []string) error {
			base := findingsDaemonBase(*addr)
			if base == "" {
				return errors.New("triage requires a running deepai-deck daemon")
			}
			dir := strings.TrimSpace(workDir)
			if dir == "" {
				var err error
				dir, err = os.Getwd()
				if err != nil {
					return err
				}
			}
			var res findings.TriageResult
			if _, err := findingsAPIJSON(http.MethodPost, base+"/v1/findings/triage", findings.TriageRequest{
				WorkDir: dir,
				DryRun:  dryRun,
				Force:   force,
			}, &res); err != nil {
				return err
			}
			if *asJSON {
				return writePrettyJSON(c.OutOrStdout(), res)
			}
			if res.NoOp {
				fmt.Fprintln(c.OutOrStdout(), "No triage work needed.")
				return nil
			}
			if res.Run.SummaryMD != "" {
				fmt.Fprintln(c.OutOrStdout(), res.Run.SummaryMD)
			} else {
				fmt.Fprintf(c.OutOrStdout(), "triage=%s  dry_run=%v  clusters=%d  findings=%d  resolved=%d\n",
					res.Run.ID, res.DryRun, len(res.Clusters), res.Run.FindingCount, res.Run.ResolvedCount)
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&workDir, "workdir", "w", "", "Target project directory (default: cwd)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview clusters without writing to findings.db")
	cmd.Flags().BoolVar(&force, "force", false, "Run even when no new unclustered findings or HEAD changes exist")
	return cmd
}

func newFindingsExportInvariantsCmd() *cobra.Command {
	var outPath string
	cmd := &cobra.Command{
		Use:   "export-invariants",
		Short: "Export unexported agent_invariant findings as JSONL and mark them exported",
		RunE: func(c *cobra.Command, _ []string) error {
			st, err := findings.OpenStore(findingsDBPath(), deckHome())
			if err != nil {
				return err
			}
			defer st.Close()

			var buf bytes.Buffer
			n, err := st.ExportInvariants(c.Context(), &buf)
			if err != nil {
				return err
			}
			if strings.TrimSpace(outPath) != "" {
				if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
					return err
				}
				if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
					return err
				}
				fmt.Fprintf(c.ErrOrStderr(), "Exported %d invariant finding(s) to %s\n", n, outPath)
				return nil
			}
			_, err = c.OutOrStdout().Write(buf.Bytes())
			return err
		},
	}
	cmd.Flags().StringVarP(&outPath, "output", "o", "", "Write JSONL output to file (default: stdout)")
	return cmd
}

func writePrettyJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
