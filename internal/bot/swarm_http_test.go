package bot

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/millken/deepai-deck/internal/swarm"
)

func TestWebAssetsAndWorkspacesAndSwarmHTTP(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()
	m, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          NewMemoryStore(),
		WorkDir:        dirA,
		MultiWorkspace: true,
		BotDataDir:     t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(t.Context())

	sm, err := swarm.NewManager(swarm.Options{
		DataDir: t.TempDir(),
		Host:    &SwarmHost{Manager: m},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	m.SetSwarmManager(sm)

	ts := httptest.NewServer(NewServer(ServerOptions{
		Manager: m,
		Token:   "secret-tok",
	}))
	defer ts.Close()

	// 1. Verify embedded 3-column ES-module Web assets serve 200 OK.
	for _, tc := range []struct {
		path string
		want string
	}{
		{"/", "DeepAI Deck"},
		{"/styles.css", ".swarm-pane"},
		{"/app.js", "SwarmPaneController"},
		{"/swarm.js", "renderMentionGraph"},
		{"/graph.js", "export function renderMentionGraph"},
	} {
		resp, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d, want 200", tc.path, resp.StatusCode)
		}
		if !strings.Contains(string(body), tc.want) {
			t.Fatalf("GET %s missing expected content %q", tc.path, tc.want)
		}
	}

	reqJSON := func(method, path, bearer, memTok string, body any) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if memTok != "" {
			req.Header.Set("X-Swarm-Member-Token", memTok)
		} else if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// 2. Multi-workspace registry + session creation with explicit work_dir.
	resp := reqJSON(http.MethodPost, "/v1/workspaces", "secret-tok", "", map[string]string{"path": dirB})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/workspaces status=%d", resp.StatusCode)
	}
	sess, err := m.CreateSession(CreateSessionRequest{Title: "ws-b", WorkDir: dirB})
	if err != nil {
		t.Fatalf("CreateSession dirB: %v", err)
	}
	if sess.WorkDir == "" {
		t.Fatal("expected canonical WorkDir on created session")
	}

	// 3. Swarm HTTP list / get / post (member token rejected when invalid, allowed when valid).
	st, err := sm.EnsureSwarm(DefaultBotID, sess.ID, dirB, "HTTP Test Swarm", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sm.AddMember(t.Context(), st.ID, swarm.AddMemberRequest{
		Name: "reviewer", Role: "reviewer", Driver: "deepai", Permission: "readonly",
	}); err != nil {
		t.Fatal(err)
	}
	resp = reqJSON(http.MethodGet, "/v1/swarms", "secret-tok", "", nil)
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "HTTP Test Swarm") {
		t.Fatalf("GET /v1/swarms status=%d body=%s", resp.StatusCode, string(raw))
	}

	badResp := reqJSON(http.MethodPost, "/v1/swarms/"+st.ID+"/messages", "", "wrong-token", map[string]string{"text": "hi"})
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad member token, got %d", badResp.StatusCode)
	}

	postResp := reqJSON(http.MethodPost, "/v1/swarms/"+st.ID+"/messages", "secret-tok", "", map[string]string{"text": "hello board"})
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/swarms/{id}/messages status=%d, want 201", postResp.StatusCode)
	}

	trResp := reqJSON(http.MethodGet, "/v1/swarms/"+st.ID+"/members/reviewer/transcript", "secret-tok", "", nil)
	trResp.Body.Close()
	if trResp.StatusCode != http.StatusOK {
		t.Fatalf("GET transcript status=%d, want 200", trResp.StatusCode)
	}

	// 4. Swarm role-model config API (GET / PUT / PATCH).
	putCfg := reqJSON(http.MethodPut, "/v1/swarms/config", "secret-tok", "", map[string]any{
		"coding": map[string]string{"driver": "claude", "model": "sonnet"},
		"review": map[string]string{"driver": "agy", "permission": "readonly"},
	})
	putBody, _ := io.ReadAll(putCfg.Body)
	putCfg.Body.Close()
	if putCfg.StatusCode != http.StatusOK || !strings.Contains(string(putBody), `"sonnet"`) {
		t.Fatalf("PUT /v1/swarms/config status=%d body=%s", putCfg.StatusCode, string(putBody))
	}
	patchCfg := reqJSON(http.MethodPatch, "/v1/swarms/config", "secret-tok", "", map[string]any{
		"review": map[string]string{"model": "gemini-pro"},
	})
	patchBody, _ := io.ReadAll(patchCfg.Body)
	patchCfg.Body.Close()
	if patchCfg.StatusCode != http.StatusOK || !strings.Contains(string(patchBody), `"gemini-pro"`) || !strings.Contains(string(patchBody), `"agy"`) {
		t.Fatalf("PATCH /v1/swarms/config status=%d body=%s", patchCfg.StatusCode, string(patchBody))
	}
	getCfg := reqJSON(http.MethodGet, "/v1/swarms/config", "secret-tok", "", nil)
	getBody, _ := io.ReadAll(getCfg.Body)
	getCfg.Body.Close()
	if getCfg.StatusCode != http.StatusOK || !strings.Contains(string(getBody), `"cli_drivers"`) {
		t.Fatalf("GET /v1/swarms/config status=%d body=%s", getCfg.StatusCode, string(getBody))
	}

	// 5. Programmatic swarm creation, member add/switch, and finish.
	createResp := reqJSON(http.MethodPost, "/v1/swarms", "secret-tok", "", map[string]any{
		"title":    "API Created Swarm",
		"work_dir": dirB,
		"coding":   map[string]string{"driver": "deepai"},
		"members": []map[string]string{
			{"name": "coder", "role": "worker"},
		},
	})
	createBody, _ := io.ReadAll(createResp.Body)
	createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/swarms status=%d body=%s", createResp.StatusCode, string(createBody))
	}
	var created struct {
		Swarm struct {
			ID string `json:"id"`
		} `json:"swarm"`
	}
	if err := json.Unmarshal(createBody, &created); err != nil || created.Swarm.ID == "" {
		t.Fatalf("bad POST /v1/swarms body: %s", string(createBody))
	}
	addMemResp := reqJSON(http.MethodPost, "/v1/swarms/"+created.Swarm.ID+"/members", "secret-tok", "", map[string]any{
		"name": "rev2", "role": "reviewer",
	})
	addMemBody, _ := io.ReadAll(addMemResp.Body)
	addMemResp.Body.Close()
	if addMemResp.StatusCode != http.StatusCreated || !strings.Contains(string(addMemBody), `"gemini-pro"`) {
		t.Fatalf("POST /members status=%d body=%s", addMemResp.StatusCode, string(addMemBody))
	}
	patchMemResp := reqJSON(http.MethodPatch, "/v1/swarms/"+created.Swarm.ID+"/members/coder", "secret-tok", "", map[string]any{
		"driver": "opencode", "model": "fast",
	})
	patchMemBody, _ := io.ReadAll(patchMemResp.Body)
	patchMemResp.Body.Close()
	if patchMemResp.StatusCode != http.StatusOK || !strings.Contains(string(patchMemBody), `"opencode"`) {
		t.Fatalf("PATCH /members/coder status=%d body=%s", patchMemResp.StatusCode, string(patchMemBody))
	}
	finResp := reqJSON(http.MethodPost, "/v1/swarms/"+created.Swarm.ID+"/finish", "secret-tok", "", map[string]any{
		"summary": "done via api",
	})
	finBody, _ := io.ReadAll(finResp.Body)
	finResp.Body.Close()
	if finResp.StatusCode != http.StatusOK || !strings.Contains(string(finBody), `"completed"`) {
		t.Fatalf("POST /finish status=%d body=%s", finResp.StatusCode, string(finBody))
	}
}
