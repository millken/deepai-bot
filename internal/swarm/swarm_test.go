package swarm

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMentionsAndChannels(t *testing.T) {
	names := []string{"coordinator", "worker-1", "worker-2", "reviewer"}
	direct, all, chans := MentionsOf("cc @worker check @Reviewer and @#parser @#main not email@worker-1.com", names)
	if all {
		t.Fatal("unexpected @all")
	}
	wantDirect := []string{"reviewer", "worker-1", "worker-2"}
	if strings.Join(direct, ",") != strings.Join(wantDirect, ",") {
		t.Fatalf("direct=%v, want %v", direct, wantDirect)
	}
	if strings.Join(chans, ",") != "parser" {
		t.Fatalf("channels=%v, want [parser]", chans)
	}

	_, all2, _ := MentionsOf("ping @all!", names)
	if !all2 {
		t.Fatal("expected @all match")
	}

	if !MemberSees("worker", nil, "main") {
		t.Fatal("worker must see main")
	}
	if MemberSees("worker", nil, "parser") {
		t.Fatal("unsubscribed worker must not see #parser")
	}
	if !MemberSees("worker", []string{"parser"}, "parser") {
		t.Fatal("subscribed worker must see #parser")
	}
	if !MemberSees("coordinator", nil, "parser") {
		t.Fatal("coordinator must see every channel")
	}
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init")
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "main.go")
	run("commit", "-m", "init")
	return dir
}

func TestWorktreeLifecycleAndDiff(t *testing.T) {
	repo := initTempGitRepo(t)
	wtRoot := t.TempDir()
	ctx := context.Background()

	wtDir, writeRoot, branch, base, err := PrepareWorkspace(ctx, repo, wtRoot, "sw_test", "coder", "share")
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}
	if writeRoot != wtDir || !strings.HasPrefix(branch, "swarm/sw_test/coder") || base == "" {
		t.Fatalf("unexpected workspace outputs: wt=%q writeRoot=%q branch=%q base=%q", wtDir, writeRoot, branch, base)
	}
	if err := os.WriteFile(filepath.Join(wtDir, "main.go"), []byte("package main\nfunc main() { println(\"hi\") }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mem := &MemberState{Name: "coder", WorkspaceMode: "share", WorkDir: wtDir, Branch: branch, BaseCommit: base}
	rep, err := InspectDiff(ctx, mem, 64*1024)
	if err != nil {
		t.Fatalf("InspectDiff: %v", err)
	}
	if !rep.Dirty || !strings.Contains(rep.Diff, "println") {
		t.Fatalf("expected dirty diff containing println, got dirty=%v diff=%q", rep.Dirty, rep.Diff)
	}
	if err := CleanupWorkspace(ctx, mem, repo, false); !errors.Is(err, ErrUnmergedWork) {
		t.Fatalf("expected ErrUnmergedWork without force, got %v", err)
	}
	// Commit inside worktree and verify unmerged commit also blocks cleanup without force.
	for _, args := range [][]string{{"add", "main.go"}, {"commit", "-m", "edit"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = wtDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, string(out))
		}
	}
	if err := CleanupWorkspace(ctx, mem, repo, false); !errors.Is(err, ErrUnmergedWork) {
		t.Fatalf("expected ErrUnmergedWork for unmerged commit, got %v", err)
	}
	if err := CleanupWorkspace(ctx, mem, repo, true); err != nil {
		t.Fatalf("force CleanupWorkspace: %v", err)
	}
	if _, err := os.Stat(wtDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worktree dir still exists after force cleanup")
	}
}

type fakeHost struct {
	mu     sync.Mutex
	wakes  []string
	events []SwarmWireEvent
	wakeCh chan string
}

func newFakeHost() *fakeHost {
	return &fakeHost{wakeCh: make(chan string, 16)}
}

func (f *fakeHost) HasNativeModel(string) bool { return true }
func (f *fakeHost) DefaultNativeModel() string { return "mock-model" }
func (f *fakeHost) NativeModels() []string     { return []string{"mock-model"} }
func (f *fakeHost) RunNativeWorkerTurn(context.Context, NativeTurnRequest) (NativeTurnResult, error) {
	return NativeTurnResult{FinalOutput: "@coordinator [done] native ok", Steps: 1}, nil
}
func (f *fakeHost) WakeCoordinator(_ context.Context, _, _, prompt string) error {
	f.mu.Lock()
	f.wakes = append(f.wakes, prompt)
	f.mu.Unlock()
	select {
	case f.wakeCh <- prompt:
	default:
	}
	return nil
}
func (f *fakeHost) PublishSwarmEvent(_, _ string, evt SwarmWireEvent) {
	f.mu.Lock()
	f.events = append(f.events, evt)
	f.mu.Unlock()
}

func TestHeterogeneousCLIResumeAndRelay(t *testing.T) {
	repo := initTempGitRepo(t)
	binDir := t.TempDir()
	agyLog := filepath.Join(t.TempDir(), "agy_args.log")

	// Mock claude coder: verifies --permission-mode acceptEdits and hands off to @reviewer.
	claudeScript := `#!/bin/sh
echo '{"result":"@reviewer please inspect my change","session_id":"claude-s1"}'
`
	// Mock agy reviewer: logs args, verifies --allowedTools not required, checks --conversation resume on round 2.
	agyScript := `#!/bin/sh
echo "$@" >> "` + agyLog + `"
case "$*" in
  *--conversation*)
    echo '{"result":"@coordinator [done] LGTM after round 2","conversation_id":"agy-c1"}'
    ;;
  *)
    echo '{"result":"@coder please add a test comment","conversation_id":"agy-c1"}'
    ;;
esac
`
	for name, body := range map[string]string{"claude": claudeScript, "agy": agyScript} {
		p := filepath.Join(binDir, name)
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	host := newFakeHost()
	mgr, err := NewManager(Options{
		DataDir:        t.TempDir(),
		Host:           host,
		StallInterval:  10 * time.Second,
		StallThreshold: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_coord", repo, "Heterogeneous Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "reviewer", Role: "reviewer", Driver: "agy", Permission: "readonly", WorkspaceMode: "inherit",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "coder", Role: "worker", Driver: "claude", Permission: "edit", WorkspaceMode: "share",
		Brief: "implement feature",
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for the multi-round handoff: coder -> @reviewer -> @coder -> @reviewer (--conversation agy-c1) -> @coordinator [done].
	select {
	case wake := <-host.wakeCh:
		if !strings.Contains(wake, "LGTM after round 2") {
			t.Fatalf("unexpected coordinator wakeup: %s", wake)
		}
	case <-time.After(8 * time.Second):
		snap, _ := mgr.GetSnapshot(st.ID, 50, 0)
		t.Fatalf("timed out waiting for coordinator wakeup; head=%d members=%+v msgs=%+v", snap.HeadSeq, snap.Members, snap.Messages)
	}

	logBytes, err := os.ReadFile(agyLog)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logBytes), "--conversation agy-c1") {
		t.Fatalf("expected agy to resume with --conversation agy-c1, got:\n%s", string(logBytes))
	}
	snap, err := mgr.GetSnapshot(st.ID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Edges) == 0 {
		t.Fatalf("expected mention edges in snapshot")
	}
}

func TestStallDetectorFiresOnce(t *testing.T) {
	host := newFakeHost()
	mgr, err := NewManager(Options{
		DataDir:        t.TempDir(),
		Host:           host,
		StallInterval:  50 * time.Millisecond,
		StallThreshold: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_stall", t.TempDir(), "Stall Test", false)
	if err != nil {
		t.Fatal(err)
	}
	// Post mentioning nobody.
	if _, err := mgr.PostMessage(st.ID, "coordinator", "main", "waiting silently"); err != nil {
		t.Fatal(err)
	}
	select {
	case w := <-host.wakeCh:
		if !strings.Contains(w, "[stall]") {
			t.Fatalf("expected [stall] nudge, got %s", w)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stall detector")
	}
	time.Sleep(180 * time.Millisecond)
	host.mu.Lock()
	count := len(host.wakes)
	host.mu.Unlock()
	if count != 1 {
		t.Fatalf("expected exactly 1 stall nudge for same epoch, got %d", count)
	}
}

func TestSessionTurnHook_KickoffCreatesSwarmAndBindsAllTools(t *testing.T) {
	mgr, err := NewManager(Options{
		DataDir: t.TempDir(),
		Host:    &fakeHost{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	workDir := t.TempDir()
	toolsList, promptExtra, swID := mgr.SessionTurnHook("default", "sess_kickoff", workDir, "/swarm 审查 workflow 模块", false)
	if swID == "" {
		t.Fatal("expected /swarm kickoff to create swarm immediately")
	}
	if !strings.Contains(promptExtra, "swarm coordinator") {
		t.Fatalf("expected coordinator kickoff prompt, got %q", promptExtra)
	}
	names := map[string]bool{}
	for _, tl := range toolsList {
		names[tl.Name] = true
	}
	for _, want := range []string{"swarm", "post_message", "read_board", "swarm_wait"} {
		if !names[want] {
			t.Fatalf("missing tool %q in kickoff tools: %v", want, names)
		}
	}
	snap, err := mgr.GetSnapshot(swID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Title != "审查 workflow 模块" {
		t.Fatalf("unexpected initial title: %q", snap.Title)
	}
	if len(snap.Members) != 1 || snap.Members[0].Name != "coordinator" || snap.Members[0].Status != StatusWorking || snap.Members[0].Activity != "planning..." {
		t.Fatalf("unexpected coordinator state: %+v", snap.Members)
	}
	mgr.SetCoordinatorState(swID, StatusWaiting, "")
	snap, err = mgr.GetSnapshot(swID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Members[0].Status != StatusWaiting || snap.Members[0].Activity != "" {
		t.Fatalf("expected coordinator waiting with empty activity, got %+v", snap.Members[0])
	}
}

func TestParseClaudeAndAgyOutputs(t *testing.T) {
	// claude stream-json auth error past byte 1024.
	pad := strings.Repeat("x", 1200)
	claudeStream := strings.Join([]string{
		`{"type":"system","subtype":"init","session_id":"cl-123"}`,
		`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"pkg/workflow/vm.go"}}]}}`,
		`{"type":"result","subtype":"success","is_error":true,"terminal_reason":"api_error","session_id":"cl-123","pad":"` + pad + `","result":"Failed to authenticate: OAuth session expired and could not be refreshed"}`,
	}, "\n")
	if _, sid, err := parseClaudeOutput(claudeStream); err == nil {
		t.Fatal("expected claude auth error")
	} else {
		if sid != "cl-123" {
			t.Fatalf("unexpected sid: %q", sid)
		}
		if !strings.Contains(err.Error(), "OAuth session expired") {
			t.Fatalf("real error lost: %v", err)
		}
		if kind := classifyErrorKind(err.Error()); kind != "auth" {
			t.Fatalf("expected auth kind, got %q", kind)
		}
	}
	if act := summarizeCLIActivity(`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"pkg/workflow/vm.go"}}]}}`); !strings.Contains(act, "Running Read") {
		t.Fatalf("unexpected claude activity: %q", act)
	}

	// agy stream-json NDJSON.
	agyStream := strings.Join([]string{
		`{"event":"init","conversation_id":"agy-999"}`,
		`{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"view_file"}}`,
		`{"event":"step_update","step_update":{"step_index":2,"state":"ACTIVE","step_type":"agent_response","text_delta":"hello"}}`,
		`{"event":"result","result":{"conversation_id":"agy-999","status":"SUCCESS","response":"@coordinator [done] all clear"}}`,
	}, "\n")
	txt, sid, err := parseAgyOutput(agyStream)
	if err != nil {
		t.Fatal(err)
	}
	if sid != "agy-999" || txt != "@coordinator [done] all clear" {
		t.Fatalf("unexpected agy stream result: sid=%q txt=%q", sid, txt)
	}
	if act := summarizeCLIActivity(`{"event":"step_update","step_update":{"step_index":3,"state":"ACTIVE","step_type":"view_file"}}`); !strings.Contains(act, "step #3: view_file") {
		t.Fatalf("unexpected agy activity: %q", act)
	}

	// agy single-object JSON with "response" field (no raw JSON leak).
	agySingle := `{"conversation_id":"agy-single","status":"SUCCESS","response":"clean review text"}`
	txt, sid, err = parseAgyOutput(agySingle)
	if err != nil || sid != "agy-single" || txt != "clean review text" {
		t.Fatalf("unexpected agy single result: sid=%q txt=%q err=%v", sid, txt, err)
	}

	// sanitizedCLIEnv drops deepai provider keys while preserving DEEPAI_SWARM_*.
	t.Setenv("ANTHROPIC_API_KEY", "sk-leaked")
	t.Setenv("ANTHROPIC_BASE_URL", "https://relay.invalid")
	env := sanitizedCLIEnv([]string{"DEEPAI_SWARM_ID=sw_test"})
	hasSwarm := false
	for _, kv := range env {
		if strings.HasPrefix(kv, "ANTHROPIC_API_KEY=") || strings.HasPrefix(kv, "ANTHROPIC_BASE_URL=") {
			t.Fatalf("env var should have been stripped: %s", kv)
		}
		if kv == "DEEPAI_SWARM_ID=sw_test" {
			hasSwarm = true
		}
	}
	if !hasSwarm {
		t.Fatal("missing DEEPAI_SWARM_ID in sanitized env")
	}
}

func TestWorkerErrorSetsStatusErrorAndWakesCoordinator(t *testing.T) {
	binDir := t.TempDir()
	claudeScript := `#!/bin/sh
echo '{"type":"result","is_error":true,"terminal_reason":"api_error","session_id":"c-err","usage":{"input_tokens":0},"result":"Failed to authenticate: OAuth session expired and could not be refreshed"}'
exit 1
`
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte(claudeScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	host := newFakeHost()
	mgr, err := NewManager(Options{
		DataDir:        t.TempDir(),
		Host:           host,
		StallInterval:  10 * time.Second,
		StallThreshold: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_err", t.TempDir(), "Err Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "rev", Role: "reviewer", Driver: "claude", Permission: "readonly", Brief: "review",
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case wake := <-host.wakeCh:
		if !strings.Contains(wake, "<swarm_error") || !strings.Contains(wake, `kind="auth"`) {
			t.Fatalf("unexpected error wake: %s", wake)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for immediate error wakeup")
	}

	snap, err := mgr.GetSnapshot(st.ID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	var rev *MemberView
	for i := range snap.Members {
		if snap.Members[i].Name == "rev" {
			rev = &snap.Members[i]
		}
	}
	if rev == nil || rev.Status != StatusError || rev.ErrorKind != "auth" {
		t.Fatalf("expected rev in StatusError/auth, got %+v", rev)
	}
	if !strings.Contains(rev.LastError, "claude login") || !strings.Contains(rev.LastError, "OAuth session expired") {
		t.Fatalf("expected clean actionable error, got %q", rev.LastError)
	}
	sums := mgr.ListSwarms("", "")
	if len(sums) != 1 || sums[0].Errors != 1 || sums[0].Waiting != 0 {
		t.Fatalf("unexpected summary counts: %+v", sums)
	}
}

func TestSwarmCompleteIfIdleAndFinish(t *testing.T) {
	mgr, err := NewManager(Options{
		DataDir: t.TempDir(),
		Host:    newFakeHost(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_done", t.TempDir(), "Done Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", "main", "initial note"); err != nil {
		t.Fatal(err)
	}
	if !mgr.CompleteIfIdle(st.ID) {
		t.Fatal("expected CompleteIfIdle to close idle unparked swarm")
	}
	snap, _ := mgr.GetSnapshot(st.ID, 10, 0)
	if snap.Status != SwarmCompleted {
		t.Fatalf("expected completed, got %q", snap.Status)
	}
	// Adding a member re-activates the swarm.
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "helper", Role: "worker", Driver: "deepai",
	}); err != nil {
		t.Fatal(err)
	}
	snap, _ = mgr.GetSnapshot(st.ID, 10, 0)
	if snap.Status != SwarmActive {
		t.Fatalf("expected re-activated swarm, got %q", snap.Status)
	}
	if err := mgr.FinishSwarm(st.ID, "all wrapped up"); err != nil {
		t.Fatal(err)
	}
	snap, _ = mgr.GetSnapshot(st.ID, 10, 0)
	if snap.Status != SwarmCompleted {
		t.Fatalf("expected completed after FinishSwarm, got %q", snap.Status)
	}
}

func TestShellAliasResolutionAndReadOnlyGuard(t *testing.T) {
	raw := "env CLAUDE_CONFIG_DIR=/Users/millken/Configs/Claude HTTPS_PROXY=http://127.0.0.1:1080 HTTP_PROXY=http://127.0.0.1:1080 claude --enable-auto-mode --dangerously-skip-permissions"
	bin, env, extra := parseAliasCommand(raw)
	if bin != "claude" {
		t.Fatalf("expected bin=claude, got %q", bin)
	}
	if envValue(env, "CLAUDE_CONFIG_DIR") != "/Users/millken/Configs/Claude" ||
		envValue(env, "HTTPS_PROXY") != "http://127.0.0.1:1080" ||
		envValue(env, "HTTP_PROXY") != "http://127.0.0.1:1080" {
		t.Fatalf("unexpected alias env: %v", env)
	}
	if len(extra) != 2 || extra[0] != "--enable-auto-mode" || extra[1] != "--dangerously-skip-permissions" {
		t.Fatalf("unexpected alias extra args: %v", extra)
	}

	roArgs := filterAliasArgs(extra, []string{"-p", "hi", "--output-format", "stream-json"}, PermReadOnly)
	if len(roArgs) != 1 || roArgs[0] != "--enable-auto-mode" {
		t.Fatalf("expected readonly guard to strip --dangerously-skip-permissions, got %v", roArgs)
	}
	edArgs := filterAliasArgs(extra, []string{"-p", "hi", "--output-format", "stream-json"}, PermEdit)
	if len(edArgs) != 2 {
		t.Fatalf("expected edit mode to keep both alias flags, got %v", edArgs)
	}

	probeOut := strings.Join([]string{
		"welcome banner from zshrc!",
		"__DEEPAI_ENV__PATH=/custom/bin:/usr/bin",
		"__DEEPAI_ENV__HTTPS_PROXY=http://127.0.0.1:9999",
		"__DEEPAI_ALIAS__claude=" + raw,
		"noisy trailing output",
	}, "\n")
	prof := parseShellProbeOutput(probeOut)
	if prof.path != "/custom/bin:/usr/bin" {
		t.Fatalf("unexpected prof.path: %q", prof.path)
	}
	if envValue(prof.env, "HTTPS_PROXY") != "http://127.0.0.1:9999" {
		t.Fatalf("unexpected prof.env: %v", prof.env)
	}
	if prof.aliases["claude"] != raw {
		t.Fatalf("unexpected alias parse: %q", prof.aliases["claude"])
	}

	t.Setenv("ANTHROPIC_API_KEY", "sk-leaked")
	t.Setenv("ANTHROPIC_BASE_URL", "https://relay.invalid")
	merged := mergeEnv(sanitizedCLIEnv(nil), prof.env, env, []string{"DEEPAI_SWARM_ID=sw_1"})
	if envValue(merged, "ANTHROPIC_API_KEY") != "" || envValue(merged, "ANTHROPIC_BASE_URL") != "" {
		t.Fatalf("expected deepai keys stripped: %v", merged)
	}
	if envValue(merged, "HTTPS_PROXY") != "http://127.0.0.1:1080" {
		t.Fatalf("expected alias HTTPS_PROXY to override shell env, got %q", envValue(merged, "HTTPS_PROXY"))
	}
	if envValue(merged, "CLAUDE_CONFIG_DIR") != "/Users/millken/Configs/Claude" || envValue(merged, "DEEPAI_SWARM_ID") != "sw_1" {
		t.Fatalf("missing expected merged env vars: %v", merged)
	}
}

func TestSwarmConfigPersistenceAndRoleFallback(t *testing.T) {
	dataDir := t.TempDir()
	host := newFakeHost()
	mgr, err := NewManager(Options{DataDir: dataDir, Host: host})
	if err != nil {
		t.Fatal(err)
	}

	saved, err := mgr.SetConfig(SwarmConfig{
		CoordinatorModel: "smart",
		Coding:           RoleModelConfig{Driver: "claude", Model: "sonnet", Workspace: "share"},
		Review:           RoleModelConfig{Driver: "agy", Permission: PermReadOnly},
	})
	if err != nil {
		t.Fatal(err)
	}
	if saved.Coding.Driver != "claude" || saved.Review.Driver != "agy" {
		t.Fatalf("unexpected saved config: %+v", saved)
	}
	patched, err := mgr.PatchConfig(SwarmConfig{
		Review: RoleModelConfig{Model: "gemini-pro"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if patched.Review.Driver != "agy" || patched.Review.Model != "gemini-pro" || patched.Coding.Model != "sonnet" {
		t.Fatalf("unexpected patched config: %+v", patched)
	}
	mgr.Close()

	// Reload from disk into a fresh Manager.
	mgr2, err := NewManager(Options{DataDir: dataDir, Host: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()
	got := mgr2.GetConfig()
	if got.CoordinatorModel != "smart" || got.Coding.Workspace != "share" || got.Review.Model != "gemini-pro" {
		t.Fatalf("config did not persist across restart: %+v", got)
	}

	// SessionTurnHook injects configured defaults into kickoff prompt.
	_, promptExtra, swID := mgr2.SessionTurnHook("default", "sess_cfg", t.TempDir(), "/swarm test defaults", false)
	if !strings.Contains(promptExtra, "coding (role=worker): driver=claude, model=sonnet, workspace=share") ||
		!strings.Contains(promptExtra, "review (role=reviewer): driver=agy, model=gemini-pro, permission=readonly") {
		t.Fatalf("missing role defaults in prompt:\n%s", promptExtra)
	}

	// AddMember fills role defaults when driver/model/workspace/permission are omitted.
	repo := initTempGitRepo(t)
	st, err := mgr2.EnsureSwarm("default", "sess_cfg_repo", repo, "Repo Config Test", false)
	if err != nil {
		t.Fatal(err)
	}
	coder, err := mgr2.AddMember(context.Background(), st.ID, AddMemberRequest{Name: "coder", Role: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	if coder.Driver != "claude" || coder.Model != "sonnet" || coder.WorkspaceMode != "share" {
		t.Fatalf("expected coding defaults on coder, got %+v", coder)
	}
	rev, err := mgr2.AddMember(context.Background(), st.ID, AddMemberRequest{Name: "rev", Role: "reviewer"})
	if err != nil {
		t.Fatal(err)
	}
	if rev.Driver != "agy" || rev.Model != "gemini-pro" || rev.Permission != PermReadOnly {
		t.Fatalf("expected review defaults on reviewer, got %+v", rev)
	}

	// Per-swarm override does not mutate global config.
	if _, err := mgr2.SetSwarmConfig(swID, &SwarmConfig{Review: RoleModelConfig{Driver: "deepai"}}); err != nil {
		t.Fatal(err)
	}
	if mgr2.EffectiveConfig(swID).Review.Driver != "deepai" || mgr2.EffectiveConfig(swID).Review.Model != "" {
		t.Fatalf("unexpected per-swarm override: %+v", mgr2.EffectiveConfig(swID))
	}
	if mgr2.GetConfig().Review.Driver != "agy" {
		t.Fatalf("global config mutated: %+v", mgr2.GetConfig())
	}
}
