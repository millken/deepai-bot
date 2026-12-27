package findings

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	ghCmdTimeout           = 15 * time.Second
	actionDBCleanupTimeout = 5 * time.Second
)

var skillNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)

func (s *Service) deferReleaseAction(ctx context.Context, id, actionType, token string, completed *bool) {
	if *completed {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), actionDBCleanupTimeout)
	defer cancel()
	if err := s.store.ReleaseAction(rctx, id, token, time.Now().UTC()); err != nil {
		s.logger.Warn("findings release action failed", "finding_id", id, "action_type", actionType, "error", err)
	}
}

func (s *Service) completeActionCtx(ctx context.Context, id, actionType, token string, ref ActionRef) (Finding, error) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), actionDBCleanupTimeout)
	defer cancel()
	updated, err := s.store.CompleteAction(cctx, id, actionType, token, ref, time.Now().UTC())
	if err != nil {
		s.logger.Error("findings complete action failed after side effect", "finding_id", id, "action_type", actionType, "ref", ref, "error", err)
		return Finding{}, fmt.Errorf("complete %s action (created ref %+v): %w", actionType, ref, err)
	}
	return updated, nil
}

func encodeNoEscapeJSON(s string) (string, error) {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return "", err
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}

// ActionSwarm atomically claims an open finding and launches a fix swarm.
func (s *Service) ActionSwarm(ctx context.Context, id string, disableFindingsOverride *bool) (ActionResult, error) {
	if s.cfg.SwarmLauncher == nil {
		return ActionResult{}, fmt.Errorf("%w: swarm launcher is not configured", ErrInvalidInput)
	}
	claimed, token, err := s.store.ClaimAction(ctx, id, ActionTypeSwarm, time.Now().UTC())
	if err != nil {
		return ActionResult{}, err
	}
	completed := false
	defer s.deferReleaseAction(ctx, id, ActionTypeSwarm, token, &completed)

	disableFindings := false
	if disableFindingsOverride != nil {
		disableFindings = *disableFindingsOverride
	}
	prompt := buildSwarmFixPrompt(claimed)
	sessionID, swarmID, err := s.cfg.SwarmLauncher.LaunchFixSwarm(ctx, claimed, prompt, disableFindings)
	if err != nil {
		if sessionID != "" || swarmID != "" {
			// Avoid reverting to open when persistent session/swarm state was already created.
			completed = true
			ref := ActionRef{SessionID: sessionID, SwarmID: swarmID}
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), actionDBCleanupTimeout)
			if rerr := s.store.RecordActionRef(rctx, id, token, ref, time.Now().UTC()); rerr != nil {
				s.logger.Error("findings record partial swarm ref failed", "finding_id", id, "ref", ref, "error", rerr)
			}
			cancel()
			return ActionResult{}, fmt.Errorf("launch fix swarm (partial session_id=%s swarm_id=%s): %w", sessionID, swarmID, err)
		}
		return ActionResult{}, fmt.Errorf("launch fix swarm: %w", err)
	}
	completed = true
	ref := ActionRef{SessionID: sessionID, SwarmID: swarmID}
	updated, err := s.completeActionCtx(ctx, id, ActionTypeSwarm, token, ref)
	if err != nil {
		return ActionResult{}, err
	}
	s.recordAction(ActionTypeSwarm)
	return ActionResult{
		Finding:    updated,
		ActionType: ActionTypeSwarm,
		Ref:        ref,
	}, nil
}

// ActionIssue previews or creates a GitHub issue via gh CLI in the finding's canonical repo directory.
func (s *Service) ActionIssue(ctx context.Context, id string, req IssueActionRequest) (ActionResult, error) {
	f, err := s.store.GetFinding(ctx, id)
	if err != nil {
		return ActionResult{}, err
	}
	var secrets []string
	if s.cfg.Secrets != nil {
		secrets, err = s.cfg.Secrets.ListSecretValues(ctx, f.Provenance["bot_id"])
		if err != nil {
			s.recordDropped("secret_store_err")
			return ActionResult{}, fmt.Errorf("list bot secrets: %w", err)
		}
	}
	title := strings.TrimSpace(ScrubFullText(cmp.Or(strings.TrimSpace(req.Title), f.Title), secrets))
	body := strings.TrimSpace(ScrubFullText(cmp.Or(strings.TrimSpace(req.Body), buildIssueBody(f)), secrets))
	if title == "" {
		return ActionResult{}, fmt.Errorf("%w: issue title is required", ErrInvalidInput)
	}

	if req.Preview {
		return ActionResult{
			Finding:       f,
			ActionType:    ActionTypeIssue,
			Preview:       true,
			Title:         title,
			Body:          body,
			SimilarIssues: searchSimilarIssues(ctx, f.ProjectDir, title),
		}, nil
	}

	claimed, token, err := s.store.ClaimAction(ctx, id, ActionTypeIssue, time.Now().UTC())
	if err != nil {
		return ActionResult{}, err
	}
	completed := false
	defer s.deferReleaseAction(ctx, id, ActionTypeIssue, token, &completed)

	issueURL, err := createGitHubIssue(ctx, claimed.ProjectDir, title, body)
	if err != nil {
		return ActionResult{}, fmt.Errorf("create github issue: %w", err)
	}
	completed = true
	ref := ActionRef{IssueURL: issueURL}
	updated, err := s.completeActionCtx(ctx, id, ActionTypeIssue, token, ref)
	if err != nil {
		return ActionResult{}, err
	}
	s.recordAction(ActionTypeIssue)
	return ActionResult{
		Finding:    updated,
		ActionType: ActionTypeIssue,
		Ref:        ref,
		Title:      title,
		Body:       body,
	}, nil
}

// ActionSkill previews or safely writes a project-scoped SKILL.md under <canon_dir>/.deepai/skills/<name>/SKILL.md.
func (s *Service) ActionSkill(ctx context.Context, id string, req SkillActionRequest) (ActionResult, error) {
	f, err := s.store.GetFinding(ctx, id)
	if err != nil {
		return ActionResult{}, err
	}
	name := strings.TrimSpace(req.Name)
	if !skillNameRE.MatchString(name) {
		return ActionResult{}, fmt.Errorf("%w: skill name %q must match ^[a-z0-9][a-z0-9_-]{0,47}$", ErrInvalidInput, name)
	}
	if f.ProjectDir == "" {
		return ActionResult{}, fmt.Errorf("%w: finding project_dir is empty", ErrInvalidInput)
	}
	desc := strings.Join(strings.Fields(strings.TrimSpace(cmp.Or(req.Description, f.Title))), " ")
	if desc == "" || len([]rune(desc)) > MaxSkillDescRunes {
		return ActionResult{}, fmt.Errorf("%w: skill description is required and must be at most %d characters", ErrInvalidInput, MaxSkillDescRunes)
	}
	body := strings.TrimSpace(req.Content)
	if body == "" {
		body = strings.TrimSpace(f.Detail)
		if f.Evidence != "" {
			body += "\n\n## Evidence\n\n" + f.Evidence
		}
	}
	if body == "" || len(body) > MaxSkillBytes {
		return ActionResult{}, fmt.Errorf("%w: skill content is required and must be at most %d bytes", ErrInvalidInput, MaxSkillBytes)
	}
	descJSON, err := encodeNoEscapeJSON(desc)
	if err != nil {
		return ActionResult{}, fmt.Errorf("%w: encode skill description: %v", ErrInvalidInput, err)
	}
	doc := fmt.Sprintf("---\nname: %s\ndescription: %s\n---\n\n%s\n", name, descJSON, body)

	if s.cfg.SkillValidator == nil {
		if !req.Preview {
			return ActionResult{}, fmt.Errorf("%w: skill validator is required to write project skills", ErrInvalidInput)
		}
	} else {
		botID := f.Provenance["bot_id"]
		for _, candidate := range []string{desc, body, doc} {
			if err := s.cfg.SkillValidator.Validate(ctx, botID, name, candidate); err != nil {
				return ActionResult{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
			}
		}
	}

	relDir := filepath.Join(".deepai", "skills", name)
	relPath := filepath.Join(relDir, "SKILL.md")
	targetPath := filepath.Join(f.ProjectDir, relPath)

	if req.Preview {
		return ActionResult{
			Finding:    f,
			ActionType: ActionTypeSkill,
			Preview:    true,
			SkillName:  name,
			SkillPath:  targetPath,
			Content:    doc,
		}, nil
	}

	root, err := os.OpenRoot(f.ProjectDir)
	if err != nil {
		return ActionResult{}, fmt.Errorf("open project root: %w", err)
	}
	defer root.Close()

	if !req.Overwrite {
		if _, statErr := root.Stat(relPath); statErr == nil {
			return ActionResult{}, fmt.Errorf("%w: %s", ErrSkillExists, targetPath)
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return ActionResult{}, fmt.Errorf("stat skill path: %w", statErr)
		}
	}

	claimed, token, err := s.store.ClaimAction(ctx, id, ActionTypeSkill, time.Now().UTC())
	if err != nil {
		return ActionResult{}, err
	}
	completed := false
	defer s.deferReleaseAction(ctx, id, ActionTypeSkill, token, &completed)

	if err := writeConfinedSkill(root, relDir, relPath, []byte(doc), req.Overwrite); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return ActionResult{}, fmt.Errorf("%w: %s", ErrSkillExists, targetPath)
		}
		return ActionResult{}, err
	}
	completed = true
	ref := ActionRef{SkillPath: filepath.Join(claimed.ProjectDir, relPath)}
	updated, err := s.completeActionCtx(ctx, id, ActionTypeSkill, token, ref)
	if err != nil {
		return ActionResult{}, err
	}
	s.recordAction(ActionTypeSkill)
	return ActionResult{
		Finding:    updated,
		ActionType: ActionTypeSkill,
		Ref:        ref,
		SkillName:  name,
		SkillPath:  ref.SkillPath,
		Content:    doc,
	}, nil
}

// UpdateFindingStatus transitions a finding to resolved, dismissed, or resets stuck actioning to open.
func (s *Service) UpdateFindingStatus(ctx context.Context, id, status, reason string) (Finding, error) {
	updated, counted, err := s.store.updateStatus(ctx, id, status, reason, time.Now().UTC())
	if err != nil {
		return Finding{}, err
	}
	if counted && (status == StatusResolved || status == StatusDismissed) {
		s.recordAction(status)
	}
	return updated, nil
}

func writeConfinedSkill(root *os.Root, relDir, relPath string, data []byte, overwrite bool) error {
	if err := root.MkdirAll(relDir, 0o700); err != nil {
		return fmt.Errorf("create project skill dir: %w", err)
	}
	if !overwrite {
		f, err := root.OpenFile(relPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if _, werr := f.Write(data); werr != nil {
			_ = f.Close()
			_ = root.Remove(relPath)
			return fmt.Errorf("write SKILL.md: %w", werr)
		}
		if cerr := f.Close(); cerr != nil {
			return fmt.Errorf("close SKILL.md: %w", cerr)
		}
		return nil
	}
	tmpRel := fmt.Sprintf("%s.%d.tmp", relPath, time.Now().UnixNano())
	if err := root.WriteFile(tmpRel, data, 0o600); err != nil {
		return fmt.Errorf("write temp SKILL.md: %w", err)
	}
	if err := root.Rename(tmpRel, relPath); err != nil {
		_ = root.Remove(tmpRel)
		return fmt.Errorf("commit SKILL.md: %w", err)
	}
	return nil
}

func buildSwarmFixPrompt(f Finding) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Investigate and fix project finding %s: %s\n\n", f.ID, f.Title)
	fmt.Fprintf(&b, "Details:\n%s\n", f.Detail)
	if len(f.Files) > 0 {
		fmt.Fprintf(&b, "\nRelevant files:\n")
		for _, fp := range f.Files {
			fmt.Fprintf(&b, "- %s\n", fp)
		}
	}
	if f.Evidence != "" {
		fmt.Fprintf(&b, "\nEvidence:\n%s\n", f.Evidence)
	}
	if sid := f.Provenance["session_id"]; sid != "" {
		fmt.Fprintf(&b, "\nSource session: %s\n", sid)
	}
	return b.String()
}

func buildIssueBody(f Finding) string {
	var b strings.Builder
	b.WriteString(f.Detail)
	b.WriteString("\n")
	if len(f.Files) > 0 {
		b.WriteString("\n### Files\n")
		for _, fp := range f.Files {
			fmt.Fprintf(&b, "- `%s`\n", fp)
		}
	}
	if f.Evidence != "" {
		fmt.Fprintf(&b, "\n### Evidence\n\n```\n%s\n```\n", f.Evidence)
	}
	fmt.Fprintf(&b, "\n---\nFinding ID: `%s` · Signal: `%s` · Plane: `%s`\n", f.ID, f.SignalKind, f.Plane)
	return b.String()
}

func searchSimilarIssues(parent context.Context, dir, query string) []IssueMatch {
	if dir == "" || strings.TrimSpace(query) == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, ghCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gh", "issue", "list", "--state", "open", "--search", query, "--json", "number,title,url", "--limit", "5")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	var matches []IssueMatch
	if json.Unmarshal(out, &matches) != nil {
		return nil
	}
	return matches
}

func createGitHubIssue(parent context.Context, dir, title, body string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, ghCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gh", "issue", "create", "--title", title, "--body", body)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("gh issue create failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	for line := range strings.Lines(string(out)) {
		u := strings.TrimSpace(line)
		if strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://") {
			return u, nil
		}
	}
	return "", fmt.Errorf("gh issue create returned no URL: %s", strings.TrimSpace(string(out)))
}
