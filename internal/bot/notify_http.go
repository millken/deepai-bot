package bot

import (
	"net/http"

	"github.com/millken/deepai-deck/internal/notify"
)

// NotifyStore persists the desktop-notification switch shared by the daemon,
// the `notify` CLI and the web console. *notify.Store satisfies it.
type NotifyStore interface {
	Load() notify.Config
	Save(notify.Config) error
	Path() string
}

func (s *Server) registerNotifyRoutes() {
	if s.opts.Notify == nil {
		return
	}
	s.mux.Handle("GET /v1/notify", s.auth(s.handleGetNotify))
	s.mux.Handle("PUT /v1/notify", s.auth(s.handlePutNotify))
}

func (s *Server) handleGetNotify(w http.ResponseWriter, _ *http.Request) {
	cfg := s.opts.Notify.Load()
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled":   cfg.Enabled,
		"kinds":     cfg.EffectiveKinds(),
		"all_kinds": notify.Kinds,
		"updated":   cfg.Updated,
		"file":      s.opts.Notify.Path(),
	})
}

func (s *Server) handlePutNotify(w http.ResponseWriter, r *http.Request) {
	if !principalFromContext(r.Context()).CanWrite() {
		writeError(w, http.StatusForbidden, "forbidden", "readonly token cannot change notifications")
		return
	}
	var req struct {
		Enabled  *bool    `json:"enabled"`
		Kinds    []string `json:"kinds"`
		SetKinds bool     `json:"set_kinds"`
	}
	if !readJSON(w, r, &req, true) {
		return
	}
	if req.Enabled == nil && !req.SetKinds {
		writeError(w, http.StatusBadRequest, "bad_request", "nothing to update")
		return
	}
	if req.SetKinds && !notify.ValidKinds(req.Kinds) {
		writeError(w, http.StatusBadRequest, "bad_request", "unknown kind")
		return
	}
	cfg := s.opts.Notify.Load()
	if req.Enabled != nil {
		cfg.Enabled = *req.Enabled
	}
	if req.SetKinds {
		cfg.Kinds = req.Kinds
	}
	if err := s.opts.Notify.Save(cfg); err != nil {
		writeError(w, http.StatusInternalServerError, "save_failed", err.Error())
		return
	}
	s.handleGetNotify(w, r)
}
