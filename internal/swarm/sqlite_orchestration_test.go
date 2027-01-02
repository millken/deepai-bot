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

	"github.com/millken/deepai/pkg/models"
)

func TestSQLitePersistenceAndZeroScatteredFiles(t *testing.T) {
	dataDir := t.TempDir()
	workDir := t.TempDir()

	var mu sync.Mutex
	var seenHistLengths []int
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(_ context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
			mu.Lock()
			seenHistLengths = append(seenHistLengths, len(req.History))
			mu.Unlock()
			msgs := append(append([]models.Message(nil), req.History...), models.Message{
				ID: "ai_1", Role: models.RoleAI, Content: "remembered step",
			})
			return NativeTurnResult{Messages: msgs, FinalOutput: "turn ok", Steps: 2}, nil
		},
	}

	mgr, err := NewManager(Options{DataDir: dataDir, Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SetConfig(SwarmConfig{
		Coding: RoleModelConfig{Driver: DriverDeepAI, Model: "mock-model"},
		Review: RoleModelConfig{Driver: DriverDeepAI, Permission: PermReadOnly},
	}); err != nil {
		t.Fatal(err)
	}
	st, err := mgr.EnsureSwarm("bot-x", "sess_sql", workDir, "SQLite Swarm", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.SetPlan(st.ID, Plan{
		Goal:  PlanGoal{Title: "Migrate to SQLite", Line: "Zero scattered files"},
		Tasks: map[string]string{"t1": "store"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "design", "architecture", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "w1", Role: "worker", Driver: DriverDeepAI, Brief: "build sqlite store",
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for w1's first turn (woken by brief) to complete and auto-relay "turn ok".
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := mgr.GetSnapshot(st.ID, 20, 0)
		if snap != nil && snap.HeadSeq >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mgr.Close()

	// Verify DataDir has ONLY swarms.db (zero legacy swarms/ dir or *.json/*.jsonl files).
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range entries {
		name := de.Name()
		if !strings.HasPrefix(name, "swarms.db") {
			t.Fatalf("unexpected non-SQLite file/dir in DataDir: %s", name)
		}
	}

	// Reopen manager from swarms.db and verify config, plan, channels, messages, transcripts, and native history reload.
	mgr2, err := NewManager(Options{DataDir: dataDir, Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()

	if got := mgr2.GetConfig().Coding.Model; got != "mock-model" {
		t.Fatalf("reloaded config model = %q, want mock-model", got)
	}
	snap, err := mgr2.GetSnapshot(st.ID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Plan == nil || snap.Plan.Goal.Title != "Migrate to SQLite" {
		t.Fatalf("reloaded plan = %+v", snap.Plan)
	}
	if snap.Channels["design"] == nil {
		t.Fatalf("reloaded channels missing #design: %+v", snap.Channels)
	}
	tr, err := mgr2.GetMemberTranscript(st.ID, "w1", 20)
	if err != nil || len(tr) < 2 {
		t.Fatalf("reloaded transcript len=%d err=%v", len(tr), err)
	}

	// Wake w1 after restart: it must lazy-load its persisted native history (len >= 3: prompt1, ai1, prompt2).
	if _, err := mgr2.PostMessage(st.ID, "coordinator", MainChannel, "@w1 second turn after restart"); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(seenHistLengths)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenHistLengths) < 2 || seenHistLengths[1] < 3 {
		t.Fatalf("expected persisted native history reloaded on turn 2, got hist lengths %v", seenHistLengths)
	}
}

func TestDynamicSpawningMultiRoundDiscussionAndLandingGate(t *testing.T) {
	repo := initTempGitRepo(t)
	gitRun := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
	}

	var mu sync.Mutex
	coderRounds := 0
	criticRounds := 0
	var coderFirstPrompt string

	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(_ context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
			mu.Lock()
			switch req.MemberName {
			case "coder-1":
				coderRounds++
				round := coderRounds
				if round == 1 {
					coderFirstPrompt = req.Prompt
				}
				mu.Unlock()
				content := "package main\nfunc main() { println(\"draft-v1\") }\n"
				reply := "@security-critic committed draft v1, please review"
				if round >= 2 {
					content = "package main\nfunc main() { println(\"fixed-v2\") }\n"
					reply = "@security-critic fixed nil-check in v2 commit, please re-verify"
				}
				if err := os.WriteFile(filepath.Join(req.WorkDir, "main.go"), []byte(content), 0o644); err != nil {
					return NativeTurnResult{}, err
				}
				gitRun(req.WorkDir, "add", "main.go")
				gitRun(req.WorkDir, "commit", "-m", "coder-1 round")
				return NativeTurnResult{FinalOutput: reply, Steps: 2}, nil

			case "coder-2":
				mu.Unlock()
				return NativeTurnResult{FinalOutput: "standing by on slice 2", Steps: 1}, nil

			case "security-critic":
				// Initial brief turn before coder-1 posts: park silently waiting for coder-1.
				if !strings.Contains(req.Prompt, "coder-1:") {
					mu.Unlock()
					return NativeTurnResult{FinalOutput: "", Steps: 1}, nil
				}
				criticRounds++
				round := criticRounds
				mu.Unlock()
				if round == 1 {
					return NativeTurnResult{FinalOutput: "@coder-1 [blocking] main.go:2 needs v2 fix before merge", Steps: 1}, nil
				}
				return NativeTurnResult{FinalOutput: "@coordinator [verified] round 2 commit looks solid, ready to land", Steps: 1}, nil

			default:
				mu.Unlock()
				return NativeTurnResult{FinalOutput: "noted", Steps: 1}, nil
			}
		},
	}

	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Kickoff via SessionTurnHook.
	_, kickoffPrompt, swID := mgr.SessionTurnHook("default", "sess_dyn", repo, "/swarm 动态多角色评审与修复", false)
	if swID == "" || !strings.Contains(kickoffPrompt, "task-adaptive agent topology") {
		t.Fatalf("unexpected kickoff hook: swID=%q prompt=%q", swID, kickoffPrompt)
	}
	// Turn 2+ wakeup MUST still receive active coordinator instructions (Gap 1 fix).
	_, activePrompt, _ := mgr.SessionTurnHook("default", "sess_dyn", repo, "<swarm_wakeup>update</swarm_wakeup>", false)
	if !strings.Contains(activePrompt, "Multi-round convergence check") {
		t.Fatalf("expected active coordinator prompt on turn 2+, got %q", activePrompt)
	}

	// Dynamically spawn bespoke non-fixed roles: architect + security-critic (auto-inferred readonly).
	arch, err := mgr.AddMember(context.Background(), swID, AddMemberRequest{
		Name: "architect", Role: "architect", Driver: DriverDeepAI,
	})
	if err != nil {
		t.Fatal(err)
	}
	if arch.Permission != PermReadOnly {
		t.Fatalf("role=architect permission = %q, want readonly", arch.Permission)
	}
	critic, err := mgr.AddMember(context.Background(), swID, AddMemberRequest{
		Name: "security-critic", Role: "security-critic", Driver: DriverDeepAI,
		Brief: "adversarial security & correctness reviewer",
	})
	if err != nil {
		t.Fatal(err)
	}
	if critic.Permission != PermReadOnly {
		t.Fatalf("role=security-critic permission = %q, want readonly", critic.Permission)
	}

	// Sharded add via Tasks=[...] spawns coder-1 and coder-2 in isolated share worktrees.
	coders, err := mgr.AddMembers(context.Background(), swID, AddMemberRequest{
		Name:          "coder",
		Role:          "coder",
		Driver:        DriverDeepAI,
		WorkspaceMode: "share",
		Brief:         "implement assigned slice and iterate with @security-critic",
		Tasks:         []string{"core main flow", "auxiliary helpers"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(coders) != 2 || coders[0].Name != "coder-1" || coders[1].Name != "coder-2" {
		t.Fatalf("unexpected sharded coders: %+v", coders)
	}
	coder1Dir := coders[0].WorkDir
	coder1Branch := coders[0].Branch

	// Wait for multi-round discussion: coder-1 (v1) -> @security-critic (reject) -> @coder-1 (v2) -> @security-critic -> @coordinator [verified].
	select {
	case wake := <-host.wakeCh:
		if !strings.Contains(wake, "[verified]") {
			t.Fatalf("expected [verified] coordinator wakeup, got: %s", wake)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("timed out waiting for multi-round discussion convergence")
	}

	mu.Lock()
	gotCoderRounds, gotCriticRounds, firstPrompt := coderRounds, criticRounds, coderFirstPrompt
	mu.Unlock()
	if gotCoderRounds != 2 || gotCriticRounds != 2 {
		t.Fatalf("expected 2 coder rounds and 2 critic rounds, got coder=%d critic=%d", gotCoderRounds, gotCriticRounds)
	}
	// Full team roster must expose readonly peers (architect & security-critic) even though they have no git branch.
	if !strings.Contains(firstPrompt, "@security-critic") || !strings.Contains(firstPrompt, "@architect") {
		t.Fatalf("expected full team roster in coder-1 prompt, got:\n%s", firstPrompt)
	}

	// Wait until all workers finish their turn loops before testing landing gate.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := mgr.GetSnapshot(swID, 20, 0)
		busy := false
		for _, mv := range snap.Members {
			if mv.Name != "coordinator" && mv.Status == StatusWorking {
				busy = true
			}
		}
		if !busy {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Landing gate: CompleteIfIdle and FinishSwarm MUST block while coder-1's branch is unmerged!
	if mgr.CompleteIfIdle(swID) {
		t.Fatal("CompleteIfIdle must not auto-complete while isolated worktree has unmerged commits")
	}
	if err := mgr.FinishSwarm(swID, "premature finish"); !errors.Is(err, ErrUnmergedWork) {
		t.Fatalf("FinishSwarm with unmerged branch err = %v, want ErrUnmergedWork", err)
	}

	// Coordinator merges coder-1's verified branch into main repo, then finishes cleanly.
	gitRun(repo, "merge", "--no-ff", "-m", "merge coder-1", coder1Branch)
	if err := mgr.FinishSwarm(swID, "merged and verified"); err != nil {
		t.Fatalf("FinishSwarm after merge failed: %v", err)
	}

	// Merged worktree directory and temporary branch must be auto-cleaned on finish.
	if _, err := os.Stat(coder1Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected merged worktree %s to be cleaned up on finish", coder1Dir)
	}
	mainBytes, err := os.ReadFile(filepath.Join(repo, "main.go"))
	if err != nil || !strings.Contains(string(mainBytes), "fixed-v2") {
		t.Fatalf("expected merged fixed-v2 in main repo, got %q (err=%v)", string(mainBytes), err)
	}

	// A second /swarm kickoff in the SAME session must rotate to a brand-new active swarm ID.
	_, _, swID2 := mgr.SessionTurnHook("default", "sess_dyn", repo, "/swarm 第二阶段新任务", false)
	if swID2 == "" || swID2 == swID {
		t.Fatalf("expected new swarm ID on second /swarm kickoff, got %q (prev %q)", swID2, swID)
	}
}

func TestDriverSwitchPreservesBriefAndHardenedBoundaries(t *testing.T) {
	var mu sync.Mutex
	var fallbackPrompt string
	doneFallback := make(chan struct{})
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(_ context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
			mu.Lock()
			fallbackPrompt = req.Prompt
			mu.Unlock()
			close(doneFallback)
			return NativeTurnResult{FinalOutput: "completed on fallback", Steps: 1}, nil
		},
	}

	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Isolate PATH so "claude" binary is guaranteed absent for turn 1 failure.
	t.Setenv("DEEPAI_SWARM_NO_SHELL_PROBE", "1")
	t.Setenv("PATH", t.TempDir())

	st, err := mgr.EnsureSwarm("default", "sess_fb", t.TempDir(), "Fallback Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "impl", Role: "worker", Driver: DriverClaude,
		Brief: "CRITICAL_BRIEF_PAYLOAD: refactor token validator",
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for turn 1 on missing claude binary to fail.
	select {
	case <-host.wakeCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for failed CLI error wakeup")
	}

	// Coordinator switches impl from claude -> deepai and wakes it: original brief MUST still be delivered!
	if _, err := mgr.SwitchModelAs(st.ID, "coordinator", "impl", DriverDeepAI, "mock-model"); err != nil {
		t.Fatalf("SwitchModelAs coordinator: %v", err)
	}
	// Non-privileged worker cannot switch its own execution driver across sandbox boundaries.
	if _, err := mgr.SwitchModelAs(st.ID, "impl", "impl", DriverClaude, ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("worker cross-driver SwitchModelAs err = %v, want ErrForbidden", err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@impl retry on native driver"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-doneFallback:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fallback turn")
	}
	mu.Lock()
	gotPrompt := fallbackPrompt
	mu.Unlock()
	if !strings.Contains(gotPrompt, "CRITICAL_BRIEF_PAYLOAD: refactor token validator") {
		t.Fatalf("fallback driver lost initial brief! prompt was:\n%s", gotPrompt)
	}

	// Channel ACL hardening: channel="*" must NOT bypass MemberSees, and subscribing coordinator must NOT blind it.
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "secret", "restricted", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "publicsub", "sub", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "subscribe", "publicsub", "", []string{"coordinator"}); err != nil {
		t.Fatal(err)
	}
	if !MemberSees("coordinator", []string{"publicsub"}, "secret") {
		t.Fatal("subscribing coordinator to #publicsub must not blind coordinator from #secret")
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", "secret", "top-secret-finding"); err != nil {
		t.Fatal(err)
	}
	secretMsgs, _, _, err := mgr.ReadBoard(st.ID, "impl", 0, 50, "*")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range secretMsgs {
		if m.Channel == "secret" {
			t.Fatalf("unsubscribed member bypassed channel ACL via channel='*': %+v", m)
		}
	}

	// Fenced code blocks containing @all or @impl must not trigger mentions.
	direct, all, _ := MentionsOf("Example decorator:\n```python\n@all\n@impl\ndef handler(): pass\n```\nDone.", []string{"impl"})
	if all || len(direct) != 0 {
		t.Fatalf("fenced code block triggered mentions: direct=%v all=%v", direct, all)
	}

	// lookPathIn must reject empty (".") and relative PATH entries.
	relDir := t.TempDir()
	fakeBin := filepath.Join(relDir, "claude")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	origWD, _ := os.Getwd()
	_ = os.Chdir(relDir)
	defer func() { _ = os.Chdir(origWD) }()
	if found, err := lookPathIn("claude", ":.:"+filepath.Base(relDir)); err == nil {
		t.Fatalf("lookPathIn resolved relative PATH segment to %q", found)
	}

	// >5 MiB NDJSON intermediate line must not break parseClaudeOutput or parseAgyOutput.
	hugeEvent := `{"type":"user","result":""` + `,"pad":"` + strings.Repeat("z", 5*1024*1024) + `"}`
	claudeStream := hugeEvent + "\n" + `{"type":"result","session_id":"s99","result":"clean final result"}`
	resTxt, sid, err := parseClaudeOutput(claudeStream)
	if err != nil || sid != "s99" || resTxt != "clean final result" {
		t.Fatalf("parseClaudeOutput after 5MiB line: res=%q sid=%q err=%v", shortOneLine(resTxt, 40), sid, err)
	}
}

func TestShardedWritableSpawnIsolatedAndDoneGateUnified(t *testing.T) {
	repo := initTempGitRepo(t)
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(context.Context, NativeTurnRequest) (NativeTurnResult, error) {
			return NativeTurnResult{}, errors.New("boom")
		},
	}
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	ctx := context.Background()
	st, err := mgr.EnsureSwarm("bot", "sess_shard", repo, "shard", false)
	if err != nil {
		t.Fatal(err)
	}

	// Explicit inherit for parallel writable copies is rejected.
	if _, err := mgr.AddMembers(ctx, st.ID, AddMemberRequest{Name: "dup", Driver: DriverDeepAI, WorkspaceMode: "inherit", Count: 2}); err == nil {
		t.Fatal("expected error for n=2 writable members with workspace=inherit")
	}
	// Unspecified workspace is upgraded to isolated git worktrees.
	views, err := mgr.AddMembers(ctx, st.ID, AddMemberRequest{Name: "coder", Driver: DriverDeepAI, Tasks: []string{"a", "b"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range views {
		if v.WorkspaceMode != "share" || v.WorkDir == "" || v.WorkDir == repo {
			t.Fatalf("%s: workspace=%q workdir=%q, want isolated share worktree", v.Name, v.WorkspaceMode, v.WorkDir)
		}
	}
	// Read-only parallel copies may still share the base directory.
	if _, err := mgr.AddMembers(ctx, st.ID, AddMemberRequest{Name: "critic", Role: "critic", Driver: DriverDeepAI, Count: 2}); err != nil {
		t.Fatal(err)
	}

	// A member in an unhandled error state must block "[done]" auto-completion too.
	st2, err := mgr.EnsureSwarm("bot", "sess_done", t.TempDir(), "done", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(ctx, st2.ID, AddMemberRequest{Name: "r1", Role: "reviewer", Driver: DriverDeepAI, Brief: "review"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for memberStatus(t, mgr, st2.ID, "r1") != StatusError {
		if time.Now().After(deadline) {
			t.Fatal("r1 never reached error state")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := mgr.PostMessage(st2.ID, "coordinator", MainChannel, "[done] shipped"); err != nil {
		t.Fatal(err)
	}
	if !mgr.IsSwarmActive(st2.ID) {
		t.Fatal("[done] must not complete a swarm while a member is in error state")
	}
}

func memberStatus(t *testing.T, mgr *Manager, swarmID, name string) string {
	t.Helper()
	snap, err := mgr.GetSnapshot(swarmID, 20, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range snap.Members {
		if m.Name == name {
			return m.Status
		}
	}
	return ""
}

func TestBoardTextSkipsControlAndCaps(t *testing.T) {
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: newFakeHost(), StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	st, err := mgr.EnsureSwarm("bot", "sess_board", t.TempDir(), "board", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "design", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "plan ready"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "user", "design", "side note"); err != nil {
		t.Fatal(err)
	}
	got, err := mgr.BoardText(st.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := "[coordinator#main] plan ready\n[user#design] side note\n"; got != want {
		t.Fatalf("BoardText = %q, want %q", got, want)
	}
	if capped, _ := mgr.BoardText(st.ID, 1); capped != "[coordinator#main] plan ready\n" {
		t.Fatalf("capped BoardText = %q", capped)
	}
	if _, err := mgr.BoardText("missing", 0); !errors.Is(err, ErrSwarmNotFound) {
		t.Fatalf("missing swarm err = %v", err)
	}
}
