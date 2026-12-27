package bot

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

func canonicalDir(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if strings.HasPrefix(dir, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dir = filepath.Join(home, dir[2:])
		}
	} else if dir == "~" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dir = home
		}
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return filepath.Clean(dir)
}

func validateWorkspaceDir(raw string) (string, error) {
	dir := canonicalDir(raw)
	if dir == "" {
		return "", errors.New("workspace directory is empty")
	}
	fi, err := os.Stat(dir)
	if err != nil {
		return "", fmt.Errorf("workspace %q: %w", raw, err)
	}
	if !fi.IsDir() {
		return "", fmt.Errorf("workspace %q is not a directory", raw)
	}
	return dir, nil
}

func (m *Manager) workspacesFile() string {
	if strings.TrimSpace(m.opts.BotDataDir) == "" {
		return ""
	}
	return filepath.Join(m.opts.BotDataDir, "workspaces.json")
}

func (m *Manager) loadWorkspacesLocked() {
	if m.workspaces != nil {
		return
	}
	seen := make(map[string]struct{})
	add := func(d string) {
		c := canonicalDir(d)
		if c == "" {
			return
		}
		if _, ok := seen[c]; ok {
			return
		}
		seen[c] = struct{}{}
		m.workspaces = append(m.workspaces, c)
	}
	if p := m.workspacesFile(); p != "" {
		if data, err := os.ReadFile(p); err == nil {
			var list []string
			if json.Unmarshal(data, &list) == nil {
				for _, d := range list {
					add(d)
				}
			}
		}
	}
	add(m.opts.WorkDir)
	if m.workspaces == nil {
		m.workspaces = []string{}
	}
}

func (m *Manager) saveWorkspacesLocked() {
	p := m.workspacesFile()
	if p == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return
	}
	data, err := json.MarshalIndent(m.workspaces, "", "  ")
	if err != nil {
		return
	}
	tmp := fmt.Sprintf("%s.%d.tmp", p, os.Getpid())
	if err := os.WriteFile(tmp, data, 0o600); err == nil {
		_ = os.Rename(tmp, p)
	}
}

// Workspaces returns the known workspace directories (persisted + active default).
func (m *Manager) Workspaces() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadWorkspacesLocked()
	out := slices.Clone(m.workspaces)
	if m.opts.MultiWorkspace {
		if bs, ok := m.opts.Store.(BotStore); ok {
			if metas, err := bs.ListRecentForBot(DefaultBotID, "", 100); err == nil {
				for _, meta := range metas {
					c := canonicalDir(meta.CWD)
					if c != "" && !slices.Contains(out, c) {
						out = append(out, c)
					}
				}
			}
		}
	}
	return out
}

// AddWorkspace validates and persists a workspace directory.
func (m *Manager) AddWorkspace(raw string) ([]string, error) {
	dir, err := validateWorkspaceDir(raw)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.loadWorkspacesLocked()
	if !slices.Contains(m.workspaces, dir) {
		m.workspaces = append(m.workspaces, dir)
		m.saveWorkspacesLocked()
	}
	out := slices.Clone(m.workspaces)
	m.mu.Unlock()
	return out, nil
}

func (s *Server) handleListWorkspaces(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"default":    s.m.opts.WorkDir,
		"workspaces": s.m.Workspaces(),
	})
}

func (s *Server) handleAddWorkspace(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Path string `json:"path"`
	}
	if !readJSON(w, r, &req, false) {
		return
	}
	list, err := s.m.AddWorkspace(req.Path)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_workspace", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"default":    s.m.opts.WorkDir,
		"path":       canonicalDir(req.Path),
		"workspaces": list,
	})
}

func joinPromptSections(parts ...string) string {
	var nonEmpty []string
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			nonEmpty = append(nonEmpty, t)
		}
	}
	return strings.Join(nonEmpty, "\n\n")
}
