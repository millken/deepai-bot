package main

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

func resolveCLIAppAddr(flagAddr string) string {
	if a := strings.TrimSpace(flagAddr); a != "" {
		return strings.TrimRight(a, "/")
	}
	if u := strings.TrimSpace(os.Getenv("DEEPAI_SWARM_URL")); u != "" {
		return strings.TrimRight(u, "/")
	}
	if st, err := runningStateFor(""); err == nil && st.Addr != "" {
		return "http://" + displayAddr(st.Addr)
	}
	return "http://" + defaultAddr
}

func resolveCLIToken() string {
	if t := strings.TrimSpace(os.Getenv("DEEPAI_DECK_TOKEN")); t != "" {
		return t
	}
	if data, err := os.ReadFile(tokenFile()); err == nil {
		return strings.TrimSpace(string(data))
	}
	return ""
}

func appAPIRequest(method, url, bearer, memberToken string, body any) (*http.Response, error) {
	return appAPIRequestWithTimeout(method, url, bearer, memberToken, body, 30*time.Second)
}

func appAPIRequestWithTimeout(method, url, bearer, memberToken string, body any, timeout time.Duration) (*http.Response, error) {
	var rdr io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if memberToken != "" {
		req.Header.Set("X-Swarm-Member-Token", memberToken)
	} else if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	return (&http.Client{Timeout: timeout}).Do(req)
}

func newSwarmCmd() *cobra.Command {
	var addr string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "swarm",
		Short: "Inspect and watch active agent swarms",
	}
	cmd.PersistentFlags().StringVar(&addr, "addr", "", "deepai-deck base URL (default: auto-detected)")
	cmd.PersistentFlags().BoolVar(&asJSON, "json", false, "Print raw JSON")

	cmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List swarms",
		RunE: func(c *cobra.Command, _ []string) error {
			base := resolveCLIAppAddr(addr)
			resp, err := appAPIRequest(http.MethodGet, base+"/v1/swarms", resolveCLIToken(), "", nil)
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
				Swarms []struct {
					ID      string `json:"id"`
					Title   string `json:"title"`
					Status  string `json:"status"`
					Working int    `json:"working"`
					Waiting int    `json:"waiting"`
					Killed  int    `json:"killed"`
					HeadSeq int64  `json:"head_seq"`
				} `json:"swarms"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				return err
			}
			if len(payload.Swarms) == 0 {
				fmt.Println("No swarms found.")
				return nil
			}
			for _, sw := range payload.Swarms {
				fmt.Printf("%s  %-8s  head=#%-4d  work=%d wait=%d killed=%d  %s\n",
					sw.ID, sw.Status, sw.HeadSeq, sw.Working, sw.Waiting, sw.Killed, sw.Title)
			}
			return nil
		},
	})

	cmd.AddCommand(&cobra.Command{
		Use:   "status <swarm_id>",
		Short: "Show one swarm snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			base := resolveCLIAppAddr(addr)
			resp, err := appAPIRequest(http.MethodGet, base+"/v1/swarms/"+url.PathEscape(args[0]), resolveCLIToken(), "", nil)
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
	})

	cmd.AddCommand(&cobra.Command{
		Use:   "watch <swarm_id>",
		Short: "Stream live board events for a swarm over SSE",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			targetID := args[0]
			base := resolveCLIAppAddr(addr)
			req, err := http.NewRequestWithContext(c.Context(), http.MethodGet, base+"/v1/events", nil)
			if err != nil {
				return err
			}
			req.Header.Set("Accept", "text/event-stream")
			if tok := resolveCLIToken(); tok != "" {
				req.Header.Set("Authorization", "Bearer "+tok)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := sc.Text()
				if !strings.HasPrefix(line, "data:") {
					continue
				}
				data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				var evt struct {
					Type  string         `json:"type"`
					Swarm map[string]any `json:"swarm"`
				}
				if json.Unmarshal([]byte(data), &evt) != nil {
					continue
				}
				if !strings.HasPrefix(evt.Type, "swarm_") {
					continue
				}
				sid1, _ := evt.Swarm["swarm_id"].(string)
				sid2, _ := evt.Swarm["id"].(string)
				if sid := cmp.Or(sid1, sid2); sid != "" && sid != targetID {
					continue
				}
				fmt.Println(data)
			}
			return sc.Err()
		},
	})

	var (
		cfgCoord   string
		cfgCoding  string
		cfgReview  string
		cfgCodWS   string
		cfgRevPerm string
		cfgClear   bool
	)
	cfgCmd := &cobra.Command{
		Use:   "config",
		Short: "Get or update default Swarm role models (coordinator, coding, review)",
		RunE: func(_ *cobra.Command, _ []string) error {
			base := resolveCLIAppAddr(addr)
			tok := resolveCLIToken()
			var resp *http.Response
			var err error
			switch {
			case cfgClear:
				resp, err = appAPIRequest(http.MethodPut, base+"/v1/swarms/config", tok, "", map[string]any{})
			case cfgCoord != "" || cfgCoding != "" || cfgReview != "" || cfgCodWS != "" || cfgRevPerm != "":
				patch := map[string]any{}
				if cfgCoord != "" {
					patch["coordinator_model"] = cfgCoord
				}
				if cfgCoding != "" || cfgCodWS != "" {
					c := map[string]string{}
					if cfgCoding != "" {
						d, m := parseDriverSpec(cfgCoding)
						c["driver"] = d
						if m != "" {
							c["model"] = m
						}
					}
					if cfgCodWS != "" {
						c["workspace"] = cfgCodWS
					}
					patch["coding"] = c
				}
				if cfgReview != "" || cfgRevPerm != "" {
					rv := map[string]string{}
					if cfgReview != "" {
						d, m := parseDriverSpec(cfgReview)
						rv["driver"] = d
						if m != "" {
							rv["model"] = m
						}
					}
					if cfgRevPerm != "" {
						rv["permission"] = cfgRevPerm
					}
					patch["review"] = rv
				}
				resp, err = appAPIRequest(http.MethodPatch, base+"/v1/swarms/config", tok, "", patch)
			default:
				resp, err = appAPIRequest(http.MethodGet, base+"/v1/swarms/config", tok, "", nil)
			}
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
				Config struct {
					CoordinatorModel string            `json:"coordinator_model"`
					Coding           map[string]string `json:"coding"`
					Review           map[string]string `json:"review"`
				} `json:"config"`
				CLIDrivers []string `json:"cli_drivers"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			fmt.Printf("coordinator: %s\ncoding:      %s\nreview:      %s\n",
				displayOrUnset(out.Config.CoordinatorModel),
				formatRoleSpec(out.Config.Coding),
				formatRoleSpec(out.Config.Review))
			if len(out.CLIDrivers) > 0 {
				fmt.Printf("drivers:     %s\n", strings.Join(out.CLIDrivers, ", "))
			}
			return nil
		},
	}
	cfgCmd.Flags().StringVar(&cfgCoord, "coordinator", "", "Default coordinator native model alias")
	cfgCmd.Flags().StringVar(&cfgCoding, "coding", "", "Default coding driver[:model] (e.g. claude, deepai:glm-5.4, agy)")
	cfgCmd.Flags().StringVar(&cfgReview, "review", "", "Default review driver[:model] (e.g. agy, claude:sonnet)")
	cfgCmd.Flags().StringVar(&cfgCodWS, "coding-workspace", "", "Default coding workspace mode (inherit|share|branch)")
	cfgCmd.Flags().StringVar(&cfgRevPerm, "review-permission", "", "Default review permission (readonly|edit|full)")
	cfgCmd.Flags().BoolVar(&cfgClear, "clear", false, "Clear all saved Swarm role-model defaults")

	var (
		startDir    string
		startTitle  string
		startCoord  string
		startCoding string
		startReview string
	)
	startCmd := &cobra.Command{
		Use:   "start <prompt>",
		Short: "Create and launch a Swarm via HTTP API",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			base := resolveCLIAppAddr(addr)
			body := map[string]any{
				"prompt": strings.Join(args, " "),
			}
			if startDir != "" {
				body["work_dir"] = startDir
			}
			if startTitle != "" {
				body["title"] = startTitle
			}
			if startCoord != "" {
				body["coordinator_model"] = startCoord
			}
			if startCoding != "" {
				d, m := parseDriverSpec(startCoding)
				c := map[string]string{"driver": d}
				if m != "" {
					c["model"] = m
				}
				body["coding"] = c
			}
			if startReview != "" {
				d, m := parseDriverSpec(startReview)
				rv := map[string]string{"driver": d}
				if m != "" {
					rv["model"] = m
				}
				body["review"] = rv
			}
			resp, err := appAPIRequest(http.MethodPost, base+"/v1/swarms", resolveCLIToken(), "", body)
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
				Swarm struct {
					ID string `json:"id"`
				} `json:"swarm"`
				SessionID string `json:"session_id"`
				TurnID    string `json:"turn_id"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				fmt.Println(string(raw))
				return nil
			}
			fmt.Printf("swarm_id:   %s\nsession_id: %s\nturn_id:    %s\n", out.Swarm.ID, out.SessionID, out.TurnID)
			return nil
		},
	}
	startCmd.Flags().StringVarP(&startDir, "workdir", "w", "", "Target project directory")
	startCmd.Flags().StringVar(&startTitle, "title", "", "Optional swarm title")
	startCmd.Flags().StringVar(&startCoord, "coordinator", "", "Override coordinator model for this swarm")
	startCmd.Flags().StringVar(&startCoding, "coding", "", "Override coding driver[:model] for this swarm")
	startCmd.Flags().StringVar(&startReview, "review", "", "Override review driver[:model] for this swarm")

	cmd.AddCommand(cfgCmd, startCmd)
	return cmd
}

func parseDriverSpec(spec string) (driver, model string) {
	spec = strings.TrimSpace(spec)
	if d, m, ok := strings.Cut(spec, ":"); ok {
		return strings.TrimSpace(d), strings.TrimSpace(m)
	}
	return spec, ""
}

func displayOrUnset(s string) string {
	if strings.TrimSpace(s) == "" {
		return "(default)"
	}
	return s
}

func formatRoleSpec(m map[string]string) string {
	if len(m) == 0 {
		return "(unset)"
	}
	var parts []string
	if d := m["driver"]; d != "" {
		if mod := m["model"]; mod != "" {
			parts = append(parts, d+":"+mod)
		} else {
			parts = append(parts, d)
		}
	} else if mod := m["model"]; mod != "" {
		parts = append(parts, mod)
	}
	if ws := m["workspace"]; ws != "" {
		parts = append(parts, "workspace="+ws)
	}
	if perm := m["permission"]; perm != "" {
		parts = append(parts, "permission="+perm)
	}
	if len(parts) == 0 {
		return "(unset)"
	}
	return strings.Join(parts, " ")
}

func newBoardCmd() *cobra.Command {
	var since int64
	var channel string
	cmd := &cobra.Command{
		Use:   "board",
		Short: "Read or post to a swarm board (used by external CLI workers)",
	}
	readCmd := &cobra.Command{
		Use:   "read",
		Short: "Read messages from the active swarm board",
		RunE: func(_ *cobra.Command, _ []string) error {
			base := strings.TrimRight(strings.TrimSpace(os.Getenv("DEEPAI_SWARM_URL")), "/")
			swarmID := strings.TrimSpace(os.Getenv("DEEPAI_SWARM_ID"))
			memTok := strings.TrimSpace(os.Getenv("DEEPAI_SWARM_TOKEN"))
			if base == "" || swarmID == "" || memTok == "" {
				return errors.New("DEEPAI_SWARM_URL, DEEPAI_SWARM_ID, and DEEPAI_SWARM_TOKEN must be set")
			}
			q := url.Values{"since": []string{fmt.Sprintf("%d", since)}}
			if channel != "" {
				q.Set("channel", channel)
			}
			reqURL := fmt.Sprintf("%s/v1/swarms/%s/messages?%s", base, url.PathEscape(swarmID), q.Encode())
			resp, err := appAPIRequest(http.MethodGet, reqURL, "", memTok, nil)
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
	readCmd.Flags().Int64Var(&since, "since", 0, "Return posts after this sequence number")
	readCmd.Flags().StringVar(&channel, "channel", "", "Filter by channel")

	postCmd := &cobra.Command{
		Use:   "post <text>",
		Short: "Post a message to the active swarm board",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			base := strings.TrimRight(strings.TrimSpace(os.Getenv("DEEPAI_SWARM_URL")), "/")
			swarmID := strings.TrimSpace(os.Getenv("DEEPAI_SWARM_ID"))
			memTok := strings.TrimSpace(os.Getenv("DEEPAI_SWARM_TOKEN"))
			if base == "" || swarmID == "" || memTok == "" {
				return errors.New("DEEPAI_SWARM_URL, DEEPAI_SWARM_ID, and DEEPAI_SWARM_TOKEN must be set")
			}
			resp, err := appAPIRequest(http.MethodPost, base+"/v1/swarms/"+url.PathEscape(swarmID)+"/messages", "", memTok, map[string]string{
				"text":    strings.Join(args, " "),
				"channel": channel,
			})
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
	postCmd.Flags().StringVar(&channel, "channel", "", "Target channel (default: main)")

	cmd.AddCommand(readCmd, postCmd)
	return cmd
}
