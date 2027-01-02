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
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/llm"
)

func TestWorkflowWorkDirPolicyAndWebXSSEscape(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dirA := t.TempDir()
	dirB := t.TempDir()

	// 1. Single-workspace mode rejects foreign work_dir even for admin.
	mSingle, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          NewMemoryStore(),
		WorkDir:        dirA,
		MultiWorkspace: false,
		BotDataDir:     t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mSingle.Close(t.Context())
	wfSingle, err := wfsvc.NewManager(wfsvc.Options{
		DefaultWorkDir: dirA,
		Models:         llm.NewSingleModelRegistry("openai", "test-model", "http://127.0.0.1:1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer wfSingle.Close()
	mSingle.SetWorkflowManager(wfSingle)

	tsSingle := httptest.NewServer(NewServer(ServerOptions{
		Manager: mSingle,
		Token:   "admin-tok",
	}))
	defer tsSingle.Close()

	// Verify embedded workflow.js escapes arg descriptions inside placeholder attribute (S2).
	jsResp, err := http.Get(tsSingle.URL + "/workflow.js")
	if err != nil {
		t.Fatal(err)
	}
	jsBody, _ := io.ReadAll(jsResp.Body)
	jsResp.Body.Close()
	if strings.Contains(string(jsBody), `: (a.description || "")`) {
		t.Fatal("workflow.js still interpolates unescaped a.description in placeholder attribute")
	}

	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/v1/workflows?work_dir=" + dirB, nil},
		{http.MethodPut, "/v1/workflows/script", map[string]any{"work_dir": dirB, "name": "evil", "source_code": testArtifactWFSource}},
		{http.MethodPost, "/v1/workflows/run", map[string]any{"work_dir": dirB, "name": "evil"}},
		{http.MethodPost, "/v1/workflows/clean", map[string]any{"work_dir": dirB, "dry_run": true}},
		{http.MethodGet, "/v1/workflows/runs?work_dir=" + dirB, nil},
	} {
		resp := doWFReq(t, tsSingle.URL, tc.method, tc.path, "admin-tok", tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("single-workspace %s %s status=%d, want 403", tc.method, tc.path, resp.StatusCode)
		}
	}

	// 2. Multi-workspace mode blocks non-admin tokens from unregistered directories.
	mMulti, _, srvMulti, roTok := newTestWorkflowEnv(t, dirA, nil)
	tsMulti := httptest.NewServer(srvMulti)
	defer tsMulti.Close()

	resp := doWFReq(t, tsMulti.URL, http.MethodGet, "/v1/workflows?work_dir="+dirB, roTok, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-admin unregistered work_dir status=%d, want 403", resp.StatusCode)
	}

	// Register dirB -> non-admin token is now allowed.
	if _, err := mMulti.AddWorkspace(dirB); err != nil {
		t.Fatal(err)
	}
	resp = doWFReq(t, tsMulti.URL, http.MethodGet, "/v1/workflows?work_dir="+dirB, roTok, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("non-admin registered work_dir status=%d, want 200", resp.StatusCode)
	}
}

func TestSwarmBotScopingAndExplicitSessionWorkDir(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	m, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          NewMemoryStore(),
		WorkDir:        dirA,
		MultiWorkspace: false,
		BotDataDir:     t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(t.Context())

	if _, err := m.CreateBot(t.Context(), CreateBotRequest{ID: "bot-a", Name: "Bot A"}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateBot(t.Context(), CreateBotRequest{ID: "bot-b", Name: "Bot B"}); err != nil {
		t.Fatal(err)
	}

	sm, err := swarm.NewManager(swarm.Options{
		DataDir: t.TempDir(),
		Host:    &SwarmHost{Manager: m},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	m.SetSwarmManager(sm)

	tokStore := NewMemoryTokenStore()
	tokA, err := tokStore.CreateToken(t.Context(), CreateTokenRequest{
		Name:   "tok-bot-a",
		Role:   RoleUser,
		BotIDs: []string{"bot-a"},
	})
	if err != nil {
		t.Fatal(err)
	}
	tokB, err := tokStore.CreateToken(t.Context(), CreateTokenRequest{
		Name:   "tok-bot-b",
		Role:   RoleUser,
		BotIDs: []string{"bot-b"},
	})
	if err != nil {
		t.Fatal(err)
	}

	ts := httptest.NewServer(NewServer(ServerOptions{
		Manager:      m,
		Token:        "admin-tok",
		Tokens:       tokStore,
		DisableWebUI: true,
	}))
	defer ts.Close()

	doReq := func(method, path, token string, body any) *http.Response {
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
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// Create session + swarm for bot-b.
	sessB, err := m.CreateSessionForBot("bot-b", CreateSessionRequest{Title: "sess-b"})
	if err != nil {
		t.Fatal(err)
	}

	// Explicit session_id with mismatched work_dir must be rejected (S3).
	badWD := doReq(http.MethodPost, "/v1/swarms", tokB.Token, map[string]any{
		"bot_id":     "bot-b",
		"session_id": sessB.ID,
		"work_dir":   dirB,
		"title":      "Escape Attempt",
	})
	badWD.Body.Close()
	if badWD.StatusCode != http.StatusForbidden {
		t.Fatalf("POST /v1/swarms with mismatched work_dir status=%d, want 403", badWD.StatusCode)
	}

	stB, err := sm.EnsureSwarm("bot-b", sessB.ID, dirA, "Bot B Swarm", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sm.AddMember(t.Context(), stB.ID, swarm.AddMemberRequest{
		Name: "w1", Role: "worker", Driver: swarm.DriverDeepAI,
	}); err != nil {
		t.Fatal(err)
	}

	// bot-a token must not see bot-b's swarm in list.
	listResp := doReq(http.MethodGet, "/v1/swarms", tokA.Token, nil)
	listBody, _ := io.ReadAll(listResp.Body)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || strings.Contains(string(listBody), stB.ID) {
		t.Fatalf("bot-a GET /v1/swarms leaked bot-b swarm: status=%d body=%s", listResp.StatusCode, string(listBody))
	}

	// bot-a token must get 403 on all bot-b swarm endpoints (S4).
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/v1/swarms/" + stB.ID, nil},
		{http.MethodGet, "/v1/swarms/" + stB.ID + "/messages", nil},
		{http.MethodPost, "/v1/swarms/" + stB.ID + "/messages", map[string]string{"text": "inject"}},
		{http.MethodPost, "/v1/swarms/" + stB.ID + "/members", map[string]string{"name": "x", "role": "worker"}},
		{http.MethodPatch, "/v1/swarms/" + stB.ID + "/members/w1", map[string]string{"driver": "deepai"}},
		{http.MethodGet, "/v1/swarms/" + stB.ID + "/members/w1/diff", nil},
		{http.MethodGet, "/v1/swarms/" + stB.ID + "/members/w1/transcript", nil},
		{http.MethodPost, "/v1/swarms/" + stB.ID + "/finish", map[string]string{"summary": "hijack"}},
		{http.MethodPost, "/v1/swarms/" + stB.ID + "/kill", map[string]any{"name": "w1", "force": true}},
	} {
		resp := doReq(tc.method, tc.path, tokA.Token, tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("bot-a %s %s status=%d, want 403", tc.method, tc.path, resp.StatusCode)
		}
	}

	// bot-b token can still read its own swarm.
	okResp := doReq(http.MethodGet, "/v1/swarms/"+stB.ID, tokB.Token, nil)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("bot-b GET /v1/swarms/{id} status=%d, want 200", okResp.StatusCode)
	}

	// Non-admin RoleUser token must get 403 on PUT/PATCH /v1/swarms/config and unregistered work_dir.
	for _, mth := range []string{http.MethodPut, http.MethodPatch} {
		cfgResp := doReq(mth, "/v1/swarms/config", tokB.Token, map[string]any{
			"review": map[string]string{"permission": "full"},
		})
		cfgResp.Body.Close()
		if cfgResp.StatusCode != http.StatusForbidden {
			t.Fatalf("non-admin %s /v1/swarms/config status=%d, want 403", mth, cfgResp.StatusCode)
		}
	}
	unregDir := t.TempDir()
	unregResp := doReq(http.MethodPost, "/v1/swarms", tokB.Token, map[string]any{
		"bot_id":   "bot-b",
		"work_dir": unregDir,
		"title":    "Unregistered Dir",
	})
	unregResp.Body.Close()
	if unregResp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-admin POST /v1/swarms unregistered work_dir status=%d, want 403", unregResp.StatusCode)
	}

	// App-token GET /v1/swarms/{id}/messages must NOT advance coordinator.LastReadSeq.
	if _, err := sm.PostMessage(stB.ID, "w1", "main", "update from worker"); err != nil {
		t.Fatal(err)
	}
	msgGet := doReq(http.MethodGet, "/v1/swarms/"+stB.ID+"/messages", tokB.Token, nil)
	msgGet.Body.Close()
	if msgGet.StatusCode != http.StatusOK {
		t.Fatalf("GET /messages status=%d, want 200", msgGet.StatusCode)
	}
	snapAfterGet, err := sm.GetSnapshot(stB.ID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, mv := range snapAfterGet.Members {
		if mv.Name == "coordinator" && mv.LastReadSeq != 0 {
			t.Fatalf("GET /messages mutated coordinator.LastReadSeq to %d, want 0", mv.LastReadSeq)
		}
	}

	// Restricted bot ToolAllowlist must block external CLI drivers in CheckBotDriverAllowed.
	_, err = m.CreateBot(t.Context(), CreateBotRequest{
		ID:            "bot-locked",
		Name:          "Locked",
		ToolAllowlist: []string{"read_file"},
	})
	if err != nil {
		t.Fatal(err)
	}
	host := &SwarmHost{Manager: m}
	if err := host.CheckBotDriverAllowed(t.Context(), "bot-locked", swarm.DriverClaude); err == nil {
		t.Fatal("expected restricted bot ToolAllowlist to reject external CLI driver")
	}
}
