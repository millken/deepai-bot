package swarm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/millken/deepai/pkg/models"
)

// ErrUnmergedWork refuses to destroy a worker's isolated workspace without force=true.
var ErrUnmergedWork = errors.New("workspace has uncommitted or unmerged changes")

// DiffReport summarizes changes made inside a worker's isolated git workspace.
type DiffReport struct {
	Member    string `json:"member"`
	Branch    string `json:"branch,omitempty"`
	WorkDir   string `json:"work_dir"`
	Base      string `json:"base_commit,omitempty"`
	Status    string `json:"status"`
	Commits   string `json:"commits,omitempty"`
	Stat      string `json:"stat,omitempty"`
	Diff      string `json:"diff"`
	Truncated bool   `json:"truncated,omitempty"`
	Dirty     bool   `json:"dirty,omitempty"`
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(errBuf.String())
		if msg == "" {
			msg = strings.TrimSpace(out.String())
		}
		if msg != "" {
			return out.String(), fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return out.String(), fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return out.String(), nil
}

func gitRepoRoot(ctx context.Context, dir string) (string, error) {
	out, err := runGit(ctx, dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", err
	}
	root := strings.TrimSpace(out)
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	return root, nil
}

func gitHEAD(ctx context.Context, dir string) (string, error) {
	out, err := runGit(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// PrepareWorkspace provisions a member's working directory according to mode:
//   - "inherit" (default): shares baseDir directly (no WriteRoot restriction).
//   - "share": creates a git worktree on branch swarm/<swarmID>/<member>.
//   - "branch": creates a shared local git clone on branch swarm/<swarmID>/<member>.
func PrepareWorkspace(ctx context.Context, baseDir, worktreesRoot, swarmID, memberName, mode string) (workDir, writeRoot, branch, baseCommit string, err error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" || mode == "inherit" {
		return baseDir, "", "", "", nil
	}
	if mode != "share" && mode != "branch" {
		return "", "", "", "", fmt.Errorf("invalid workspace mode %q (expected inherit, share, or branch)", mode)
	}
	if strings.TrimSpace(baseDir) == "" {
		return "", "", "", "", errors.New("swarm base work_dir is required for isolated workspace")
	}
	repoRoot, err := gitRepoRoot(ctx, baseDir)
	if err != nil {
		return "", "", "", "", fmt.Errorf("workspace %q requires a git repository (use inherit otherwise): %w", mode, err)
	}
	baseCommit, err = gitHEAD(ctx, repoRoot)
	if err != nil {
		return "", "", "", "", fmt.Errorf("resolve HEAD in %s: %w", repoRoot, err)
	}
	branch = fmt.Sprintf("swarm/%s/%s", swarmID, memberName)
	wtDir := filepath.Join(worktreesRoot, swarmID, memberName)
	if err := os.MkdirAll(filepath.Dir(wtDir), 0o700); err != nil {
		return "", "", "", "", err
	}
	_ = os.RemoveAll(wtDir)
	switch mode {
	case "share":
		_, _ = runGit(ctx, repoRoot, "worktree", "prune")
		if _, err := runGit(ctx, repoRoot, "worktree", "add", "-B", branch, wtDir, baseCommit); err != nil {
			return "", "", "", "", err
		}
	case "branch":
		if _, err := runGit(ctx, repoRoot, "clone", "--shared", repoRoot, wtDir); err != nil {
			return "", "", "", "", err
		}
		if _, err := runGit(ctx, wtDir, "checkout", "-B", branch, baseCommit); err != nil {
			_ = os.RemoveAll(wtDir)
			return "", "", "", "", err
		}
	}
	if resolved, err := filepath.EvalSymlinks(wtDir); err == nil {
		wtDir = resolved
	}
	return wtDir, wtDir, branch, baseCommit, nil
}

// InspectDiff returns status, commit list, stat, and unified diff for member's workspace.
func InspectDiff(ctx context.Context, m *MemberState, maxBytes int) (DiffReport, error) {
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	rep := DiffReport{
		Member:  m.Name,
		Branch:  m.Branch,
		WorkDir: m.WorkDir,
		Base:    m.BaseCommit,
	}
	if strings.TrimSpace(m.WorkDir) == "" {
		return rep, nil
	}
	statusOut, err := runGit(ctx, m.WorkDir, "status", "-sb")
	if err != nil {
		return rep, err
	}
	rep.Status = strings.TrimSpace(statusOut)
	porcelain, _ := runGit(ctx, m.WorkDir, "status", "--porcelain")
	rep.Dirty = strings.TrimSpace(porcelain) != ""

	var diffBuf strings.Builder
	var statBuf strings.Builder
	if m.BaseCommit != "" {
		if commits, err := runGit(ctx, m.WorkDir, "log", "--oneline", m.BaseCommit+"..HEAD"); err == nil {
			rep.Commits = strings.TrimSpace(commits)
		}
		if st, err := runGit(ctx, m.WorkDir, "diff", "--stat", m.BaseCommit); err == nil {
			statBuf.WriteString(strings.TrimSpace(st))
		}
		if d, err := runGit(ctx, m.WorkDir, "diff", m.BaseCommit); err == nil {
			diffBuf.WriteString(d)
		}
	} else {
		if st, err := runGit(ctx, m.WorkDir, "diff", "--stat"); err == nil {
			statBuf.WriteString(strings.TrimSpace(st))
		}
		if d, err := runGit(ctx, m.WorkDir, "diff"); err == nil {
			diffBuf.WriteString(d)
		}
	}
	rep.Stat = statBuf.String()
	diff := diffBuf.String()
	if len(diff) > maxBytes {
		rep.Truncated = true
		diff = models.TruncateBytes(diff, maxBytes) + fmt.Sprintf("\n... [truncated: %d bytes total]", len(diff))
	}
	rep.Diff = diff
	return rep, nil
}

// CheckWorkspaceClean verifies that an isolated worktree/clone has no
// uncommitted edits or unmerged commits. Git errors fail closed so dirty work
// is never silently deleted without force=true.
func CheckWorkspaceClean(ctx context.Context, m *MemberState, baseDir string) error {
	if m == nil || (m.WorkspaceMode != "share" && m.WorkspaceMode != "branch") {
		return nil
	}
	if strings.TrimSpace(m.WorkDir) == "" || m.WorkDir == baseDir {
		return nil
	}
	if _, err := os.Stat(m.WorkDir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	porcelain, err := runGit(ctx, m.WorkDir, "status", "--porcelain")
	if err != nil {
		return fmt.Errorf("%w: failed to inspect git status in %s (%v); pass force=true to override", ErrUnmergedWork, m.WorkDir, err)
	}
	if strings.TrimSpace(porcelain) != "" {
		return fmt.Errorf("%w: %s has uncommitted edits in %s (commit/discard or pass force=true)", ErrUnmergedWork, m.Name, m.WorkDir)
	}
	if m.BaseCommit != "" && m.Branch != "" {
		out, err := runGit(ctx, m.WorkDir, "rev-list", "--count", m.BaseCommit+"..HEAD")
		if err != nil {
			return fmt.Errorf("%w: failed to inspect commits on %s (%v); pass force=true to override", ErrUnmergedWork, m.Branch, err)
		}
		if c := strings.TrimSpace(out); c != "" && c != "0" {
			baseRoot, rerr := gitRepoRoot(ctx, baseDir)
			if rerr != nil {
				return fmt.Errorf("%w: failed to locate base git repo (%v); pass force=true to override", ErrUnmergedWork, rerr)
			}
			head, herr := gitHEAD(ctx, m.WorkDir)
			if herr != nil {
				return fmt.Errorf("%w: failed to resolve HEAD in %s (%v); pass force=true to override", ErrUnmergedWork, m.WorkDir, herr)
			}
			if _, ancErr := runGit(ctx, baseRoot, "merge-base", "--is-ancestor", head, "HEAD"); ancErr != nil {
				return fmt.Errorf("%w: %s has %s unmerged commit(s) on branch %s (merge/cherry-pick first or pass force=true)", ErrUnmergedWork, m.Name, c, m.Branch)
			}
		}
	}
	return nil
}

// CleanupWorkspace removes a member's isolated git worktree or clone.
// Unless force is true, it refuses if uncommitted changes or unmerged commits remain.
func CleanupWorkspace(ctx context.Context, m *MemberState, baseDir string, force bool) error {
	if m == nil || (m.WorkspaceMode != "share" && m.WorkspaceMode != "branch") {
		return nil
	}
	if strings.TrimSpace(m.WorkDir) == "" || m.WorkDir == baseDir {
		return nil
	}
	if _, err := os.Stat(m.WorkDir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if !force {
		if err := CheckWorkspaceClean(ctx, m, baseDir); err != nil {
			return err
		}
	}
	switch m.WorkspaceMode {
	case "share":
		repoRoot, rerr := gitRepoRoot(ctx, baseDir)
		if rerr == nil {
			_, _ = runGit(ctx, repoRoot, "worktree", "remove", "--force", m.WorkDir)
		}
		_ = os.RemoveAll(m.WorkDir)
		if rerr == nil {
			_, _ = runGit(ctx, repoRoot, "worktree", "prune")
			if m.Branch != "" {
				delFlag := "-d"
				if force {
					delFlag = "-D"
				}
				_, _ = runGit(ctx, repoRoot, "branch", delFlag, m.Branch)
			}
		}
	case "branch":
		_ = os.RemoveAll(m.WorkDir)
	}
	return nil
}
