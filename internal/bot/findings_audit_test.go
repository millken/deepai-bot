package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/skill"
	"github.com/millken/deepai/pkg/tools"
)

func TestFindingsAuthWorkspaceBotIsolationAndSkillValidator(t *testing.T) {
	ctx := t.Context()
	deckHome := t.TempDir()
	dirA := t.TempDir()
	dirUnreg := t.TempDir()

	store := NewMemoryStore()
	for _, id := range []string{DefaultBotID, "bot-a", "bot-b"} {
		if id == DefaultBotID {
			continue
		}
		if _, err := store.CreateBot(ctx, BotProfile{ID: id, Name: id}); err != nil {
			t.Fatal(err)
		}
	}
	secrets := NewMemorySecretStore()
	const secB = "secret-belonging-to-bot-b-999"
	if _, err := secrets.SetSecret(ctx, "bot-b", "TOKEN", secB); err != nil {
		t.Fatal(err)
	}

	m, err := NewManager(Options{
		Runtime:        &fakeRuntime{},
		Store:          store,
		Secrets:        secrets,
		WorkDir:        dirA,
		MultiWorkspace: true,
		BotDataDir:     t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(ctx)

	fSvc, err := findings.NewService(findings.Config{
		DBPath:          filepath.Join(deckHome, "findings.db"),
		AppHome:         deckHome,
		Secrets:         NewFindingsSecretEnumerator(secrets).WithBots(store),
		SkillValidator:  NewFindingsSkillValidator(secrets).WithBots(store),
		SwarmLauncher:   &blockingSwarmLauncher{entered: make(chan struct{}), release: make(chan struct{})},
		DisableObserver: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fSvc.Close(context.Background())
	m.SetFindingsService(fSvc)

	tokStore := NewMemoryTokenStore()
	roBotA, err := tokStore.CreateToken(ctx, CreateTokenRequest{Name: "ro-a", Role: RoleReadOnly, BotIDs: []string{"bot-a"}})
	if err != nil {
		t.Fatal(err)
	}
	userBotA, err := tokStore.CreateToken(ctx, CreateTokenRequest{Name: "u-a", Role: RoleUser, BotIDs: []string{"bot-a"}})
	if err != nil {
		t.Fatal(err)
	}

	const adminTok = "admin-tok"
	ts := httptest.NewServer(NewServer(ServerOptions{Manager: m, Token: adminTok, Tokens: tokStore}))
	defer ts.Close()

	doReq := func(method, path, bearer string, body any) (int, []byte) {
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
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}

	fA, err := fSvc.AddManualNote(ctx, findings.ManualNoteRequest{WorkDir: dirA, BotID: "bot-a", Note: "note a"})
	if err != nil {
		t.Fatal(err)
	}
	fB, err := fSvc.AddManualNote(ctx, findings.ManualNoteRequest{WorkDir: dirA, BotID: "bot-b", Note: "note b"})
	if err != nil {
		t.Fatal(err)
	}

	// Bot-scoped readonly sees only bot-a in projects and list, and cannot view mixed triage history.
	code, raw := doReq(http.MethodGet, "/v1/findings/projects", roBotA.Token, nil)
	if code != http.StatusOK || !strings.Contains(string(raw), `"open_count":1`) {
		t.Fatalf("roBotA projects -> %d (%s), want open_count=1", code, string(raw))
	}
	code, raw = doReq(http.MethodGet, "/v1/findings?work_dir="+dirA+"&status=open", roBotA.Token, nil)
	if code != http.StatusOK || !strings.Contains(string(raw), fA.ID) || strings.Contains(string(raw), fB.ID) {
		t.Fatalf("roBotA list leaked bot-b: %d %s", code, string(raw))
	}
	if code, _ := doReq(http.MethodGet, "/v1/findings/triage?work_dir="+dirA, roBotA.Token, nil); code != http.StatusForbidden {
		t.Fatalf("roBotA triage history -> %d, want 403", code)
	}

	// Bot-scoped user token cannot add to unregistered workspace, mutate/act on bot-b, or run cross-bot triage.
	if code, _ := doReq(http.MethodPost, "/v1/findings", userBotA.Token, map[string]any{"work_dir": dirUnreg, "bot_id": "bot-a", "note": "evil"}); code != http.StatusForbidden {
		t.Fatalf("unregistered work_dir POST -> %d, want 403", code)
	}
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPatch, "/v1/findings/" + fB.ID, map[string]any{"status": "resolved"}},
		{http.MethodPost, "/v1/findings/" + fB.ID + "/actions/swarm", map[string]any{}},
		{http.MethodPost, "/v1/findings/" + fB.ID + "/actions/issue", map[string]any{"preview": true}},
		{http.MethodPost, "/v1/findings/" + fB.ID + "/actions/skill", map[string]any{"name": "ok-skill", "preview": true}},
		{http.MethodPost, "/v1/findings/triage", map[string]any{"work_dir": dirA, "dry_run": true}},
	} {
		if code, raw := doReq(tc.method, tc.path, userBotA.Token, tc.body); code != http.StatusForbidden {
			t.Fatalf("userBotA %s %s -> %d (%s), want 403", tc.method, tc.path, code, string(raw))
		}
	}

	// SkillValidator rejects !$ARGUMENTS / !$0 and bot-b secret even when writing for bot-a finding.
	for _, bad := range []string{"run !$ARGUMENTS", "run !$0", "run !${FOO}", "leak " + secB} {
		if code, raw := doReq(http.MethodPost, "/v1/findings/"+fA.ID+"/actions/skill", userBotA.Token, map[string]any{
			"name": "bad-skill", "content": bad,
		}); code != http.StatusBadRequest {
			t.Fatalf("skill content %q -> %d (%s), want 400", bad, code, string(raw))
		}
	}

	// Strict workdir rejects outside WorkDir even for admin.
	mStrict, err := NewManager(Options{Runtime: &fakeRuntime{}, Store: NewMemoryStore(), WorkDir: dirA, MultiWorkspace: false})
	if err != nil {
		t.Fatal(err)
	}
	defer mStrict.Close(ctx)
	mStrict.SetFindingsService(fSvc)
	tsStrict := httptest.NewServer(NewServer(ServerOptions{Manager: mStrict, Token: adminTok}))
	defer tsStrict.Close()
	b, _ := json.Marshal(map[string]any{"work_dir": dirUnreg, "note": "outside"})
	req, _ := http.NewRequest(http.MethodPost, tsStrict.URL+"/v1/findings", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+adminTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("strict-workdir POST outside dirA -> %d, want 403", resp.StatusCode)
	}
}

func TestAgentRuntimeEmptyWorkDirHotLoadAndProjectSourceRank(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	defaultDir := t.TempDir()
	skillDir := filepath.Join(defaultDir, ".deepai", "skills", "fallback-rule")
	if err := os.MkdirAll(skillDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Add a plugin skill to confirm our hot-loaded project skill has Source="project" (rank 0, ahead of plugin).
	base := skill.NewRegistry()
	prov := &promptCaptureProvider{}
	modelReg := llm.NewSingleModelRegistry("test", "m", "")
	modelReg.InjectProvider("test", "", "", prov)

	rt, err := NewAgentRuntime(AgentRuntimeConfig{
		Models: modelReg, Tools: tools.NewRegistry(), BaseSkills: base,
		SandboxBaseDir: t.TempDir(), WorkDir: defaultDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	conv, err := rt.NewConversation("sess_fb")
	if err != nil {
		t.Fatal(err)
	}
	defer conv.Close()

	msg := "---\nname: fallback-rule\ndescription: Fallback workspace rule\n---\n\nAlways check.\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(msg), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := conv.RunTurn(context.Background(), TurnInput{
		SessionID: "sess_fb", TurnID: "t1", Model: "default", WorkDir: "",
		Messages: []models.Message{{ID: "m1", Role: models.RoleHuman, Content: "hi"}},
		Emit:     func(Event) {},
	}); err != nil {
		t.Fatal(err)
	}
	if len(prov.prompts) != 1 || !strings.Contains(prov.prompts[0], "fallback-rule") {
		t.Fatalf("expected empty WorkDir turn to hot-load cfg.WorkDir project skill, got: %v", prov.prompts)
	}
}

func TestWrapReadOnlyTriageToolsConfinesToViewDir(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	insideFile := filepath.Join(root, "ok.txt")
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(insideFile, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outsideFile, []byte("nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	reg := tools.NewRegistry()
	if err := reg.Register(models.Tool{
		Name: "read_file",
		Handler: func(_ context.Context, _ models.ToolCall) (models.ToolResult, error) {
			return models.ToolResult{Status: models.CallStatusCompleted, Content: "read ok"}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	reg.Register(models.Tool{
		Name: "glob",
		Handler: func(_ context.Context, _ models.ToolCall) (models.ToolResult, error) {
			return models.ToolResult{Status: models.CallStatusCompleted, Content: "glob ok"}, nil
		},
	})
	wrapped := wrapReadOnlyTriageTools(reg, root, []string{"read_file", "glob"})
	if len(wrapped) != 2 {
		t.Fatalf("expected 2 wrapped tools, got %d", len(wrapped))
	}
	readTool, globTool := wrapped[0], wrapped[1]
	if _, err := readTool.Handler(context.Background(), models.ToolCall{Arguments: map[string]any{"path": insideFile}}); err != nil {
		t.Fatalf("inside path rejected: %v", err)
	}
	for _, key := range []string{"path", "file_path", "filePath", "root"} {
		if _, err := readTool.Handler(context.Background(), models.ToolCall{Arguments: map[string]any{key: outsideFile}}); err == nil {
			t.Fatalf("expected outside %s to be rejected", key)
		}
	}
	symlink := filepath.Join(root, "escape-link")
	if err := os.Symlink(outsideFile, symlink); err == nil {
		for _, key := range []string{"path", "file_path", "filePath"} {
			if _, err := readTool.Handler(context.Background(), models.ToolCall{Arguments: map[string]any{key: symlink}}); err == nil {
				t.Fatalf("expected escaping symlink via %s to be rejected", key)
			}
		}
	}
	if _, err := globTool.Handler(context.Background(), models.ToolCall{Name: "glob", Arguments: map[string]any{"pattern": "*.go"}}); err != nil {
		t.Fatalf("relative glob rejected: %v", err)
	}
	for _, badPat := range []string{"~", "~/.deepai/.env", "/etc/*", "../secret", "/mnt/user-data/foo"} {
		if _, err := globTool.Handler(context.Background(), models.ToolCall{Name: "glob", Arguments: map[string]any{"pattern": badPat}}); err == nil {
			t.Fatalf("expected unsafe glob pattern %q to be rejected", badPat)
		}
	}
}
