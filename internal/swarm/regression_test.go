package swarm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSeqCitationsAndReservedNames(t *testing.T) {
	got := ExtractSeqCitations("See #1, #42, duplicate #1, #0 invalid, #99999999999999999999999999 overflow, foo#7bar.")
	want := []int64{1, 42}
	if !slices.Equal(got, want) {
		t.Fatalf("ExtractSeqCitations = %v, want %v", got, want)
	}
	for _, bad := range []string{"user", "system", "all", "main", "here", "coordinator", "coordinator-1"} {
		if ValidMemberName(bad) {
			t.Errorf("ValidMemberName(%q) = true, want false", bad)
		}
	}
}

func TestClaudePermFullFlag(t *testing.T) {
	args := cliSpecs[DriverClaude].build(cliExecReq{
		prompt:     "implement feature",
		permission: PermFull,
	})
	idx := slices.Index(args, "--permission-mode")
	if idx < 0 || idx+1 >= len(args) || args[idx+1] != "bypassPermissions" {
		t.Fatalf("claude PermFull args = %v, want --permission-mode bypassPermissions", args)
	}
}

func TestCheckStallsEmptyBoardNoPanicAndOversizedLine(t *testing.T) {
	dataDir := t.TempDir()
	host := &fakeHost{}
	mgr, err := NewManager(Options{
		DataDir:        dataDir,
		Host:           host,
		StallThreshold: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	st, err := mgr.EnsureSwarm("default", "sess_stall", t.TempDir(), "Stall Safety", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "hello"); err != nil {
		t.Fatal(err)
	}
	mgr.Close()

	// Clear swarm_messages in swarms.db while swarms.head_seq remains > 0.
	store, err := openSQLiteStore(SwarmDBPath(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec("DELETE FROM swarm_messages WHERE swarm_id = ?", st.ID); err != nil {
		t.Fatal(err)
	}
	_ = store.close()

	mgr2, err := NewManager(Options{
		DataDir:        dataDir,
		Host:           host,
		StallThreshold: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()

	// Two stall ticks past StallThreshold must not panic when e.messages is empty.
	now := time.Now().UTC()
	mgr2.checkStalls(now)
	mgr2.checkStalls(now.Add(time.Second))

	// Verify swarms.db stores and reloads messages & transcripts larger than 8 MiB without truncation.
	hugeStore, err := openSQLiteStore(SwarmDBPath(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer hugeStore.close()
	if err := hugeStore.saveSwarm(&SwarmState{ID: "sw_huge", Status: SwarmActive, CreatedAt: now, UpdatedAt: now}, nil); err != nil {
		t.Fatal(err)
	}
	hugeText := strings.Repeat("x", 9*1024*1024)
	if err := hugeStore.appendMessage("sw_huge", BoardMessage{Seq: 1, Agent: "user", Channel: MainChannel, Text: hugeText, Time: now}); err != nil {
		t.Fatal(err)
	}
	if err := hugeStore.appendMessage("sw_huge", BoardMessage{Seq: 2, Agent: "coordinator", Channel: MainChannel, Text: "after huge", Time: now}); err != nil {
		t.Fatal(err)
	}
	if err := hugeStore.appendTranscript("sw_huge", "w1", TranscriptEntry{Time: now, Kind: "assistant", Text: hugeText}); err != nil {
		t.Fatal(err)
	}
	msgs, err := hugeStore.loadMessages("sw_huge")
	if err != nil || len(msgs) != 2 || len(msgs[0].Text) != len(hugeText) || msgs[1].Text != "after huge" {
		t.Fatalf("loadMessages huge failed: len=%d err=%v", len(msgs), err)
	}
	tr, err := hugeStore.readTranscript("sw_huge", "w1", 10)
	if err != nil || len(tr) != 1 || len(tr[0].Text) != len(hugeText) {
		t.Fatalf("readTranscript huge failed: len=%d err=%v", len(tr), err)
	}
}

type blockingTurnHost struct {
	*fakeHost
	onTurn func(context.Context, NativeTurnRequest) (NativeTurnResult, error)
}

func (h *blockingTurnHost) RunNativeWorkerTurn(ctx context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
	return h.onTurn(ctx, req)
}

func TestChannelsConcurrentUnsubscribeNoRace(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(_ context.Context, _ NativeTurnRequest) (NativeTurnResult, error) {
			once.Do(func() { close(started) })
			<-release
			return NativeTurnResult{FinalOutput: "done"}, nil
		},
	}
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_race", t.TempDir(), "Channel Race", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "alpha", "a", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ChannelOp(st.ID, "coordinator", "create", "beta", "b", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "w1", Role: "worker", Driver: DriverDeepAI, Channels: []string{"alpha", "beta"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@w1 start"); err != nil {
		t.Fatal(err)
	}
	<-started
	for range 10 {
		_, _ = mgr.ChannelOp(st.ID, "coordinator", "unsubscribe", "alpha", "", []string{"w1"})
		_, _ = mgr.ChannelOp(st.ID, "coordinator", "subscribe", "alpha", "", []string{"w1"})
	}
	close(release)
}

func TestWorkerPrivilegeBoundaries(t *testing.T) {
	repo := initTempGitRepo(t)
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: newFakeHost()})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_priv", repo, "Priv Test", false)
	if err != nil {
		t.Fatal(err)
	}
	// Role "review" must default to readonly.
	rev, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "rev", Role: "review", Driver: DriverDeepAI,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rev.Permission != PermReadOnly {
		t.Fatalf("role=review permission = %q, want %q", rev.Permission, PermReadOnly)
	}
	coder, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "coder", Role: "worker", Driver: DriverDeepAI, Permission: PermEdit, WorkspaceMode: "share",
	})
	if err != nil {
		t.Fatal(err)
	}
	if coder.WorkspaceMode != "share" {
		t.Fatalf("coder workspace = %q, want share", coder.WorkspaceMode)
	}

	// Readonly reviewer cannot escalate by adding edit or full worker.
	for _, perm := range []string{PermEdit, PermFull} {
		if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
			Name: "esc-" + perm, Role: "worker", Driver: DriverDeepAI, Permission: perm, AddedBy: "rev",
		}); !errors.Is(err, ErrForbidden) {
			t.Errorf("readonly rev adding permission=%s err = %v, want ErrForbidden", perm, err)
		}
	}
	// Readonly reviewer CAN add a readonly helper.
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "rev-helper", Role: "reviewer", Driver: DriverDeepAI, Permission: PermReadOnly, AddedBy: "rev",
	}); err != nil {
		t.Fatalf("readonly rev adding readonly helper failed: %v", err)
	}

	// Isolated share-worktree coder cannot add writable helper with workspace=inherit.
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "escape-ws", Role: "worker", Driver: DriverDeepAI, Permission: PermEdit, WorkspaceMode: "inherit", AddedBy: "coder",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("isolated coder adding writable inherit helper err = %v, want ErrForbidden", err)
	}

	// Worker cannot finish, title, plan, or switch another peer's model.
	if err := mgr.FinishSwarmAs(st.ID, "rev", "hijack"); !errors.Is(err, ErrForbidden) {
		t.Errorf("FinishSwarmAs by worker err = %v, want ErrForbidden", err)
	}
	if err := mgr.SetTitleAs(st.ID, "rev", "hacked"); !errors.Is(err, ErrForbidden) {
		t.Errorf("SetTitleAs by worker err = %v, want ErrForbidden", err)
	}
	if err := mgr.SetPlanAs(st.ID, "rev", Plan{Goal: PlanGoal{Title: "hacked"}}); !errors.Is(err, ErrForbidden) {
		t.Errorf("SetPlanAs by worker err = %v, want ErrForbidden", err)
	}
	if _, err := mgr.SwitchModelAs(st.ID, "rev", "coder", DriverDeepAI, "mock-model"); !errors.Is(err, ErrForbidden) {
		t.Errorf("SwitchModelAs peer by worker err = %v, want ErrForbidden", err)
	}
	// Worker tool schema hides coordinator-only actions.
	for _, tl := range mgr.ToolsForMember(st.ID, "rev") {
		if tl.Name != "swarm" {
			continue
		}
		props := tl.InputSchema["properties"].(map[string]any)
		act := props["action"].(map[string]any)
		enum := act["enum"].([]string)
		for _, forbidden := range []string{"finish", "title", "plan"} {
			if slices.Contains(enum, forbidden) {
				t.Errorf("worker swarm tool schema exposes %q", forbidden)
			}
		}
	}
}

func TestReadOnlyCLIArgsAndAliasHardening(t *testing.T) {
	claudeArgs := cliSpecs[DriverClaude].build(cliExecReq{prompt: "review", permission: PermReadOnly})
	if idx := slices.Index(claudeArgs, "--permission-mode"); idx < 0 || idx+1 >= len(claudeArgs) || claudeArgs[idx+1] != "plan" {
		t.Fatalf("claude readonly args missing --permission-mode plan: %v", claudeArgs)
	}
	if idx := slices.Index(claudeArgs, "--disallowedTools"); idx < 0 || idx+1 >= len(claudeArgs) || !strings.Contains(claudeArgs[idx+1], "Bash") {
		t.Fatalf("claude readonly args missing --disallowedTools: %v", claudeArgs)
	}

	codexArgs := cliSpecs[DriverCodex].build(cliExecReq{prompt: "review", permission: PermReadOnly})
	if idx := slices.Index(codexArgs, "--sandbox"); idx < 0 || idx+1 >= len(codexArgs) || codexArgs[idx+1] != "read-only" {
		t.Fatalf("codex readonly args missing --sandbox read-only: %v", codexArgs)
	}

	// Alias with dangerous permission/sandbox flags and separate value tokens must be stripped completely.
	aliasArgs := []string{
		"--permission-mode", "bypassPermissions",
		"--sandbox", "danger-full-access",
		"-s", "danger-full-access",
		"--dangerously-bypass-approvals-and-sandbox",
		"--yolo",
		"--approve-mcps",
		"--model", "custom-m",
	}
	filtered := filterAliasArgs(aliasArgs, []string{"-p", "hi"}, PermReadOnly)
	want := []string{"--model", "custom-m"}
	if !slices.Equal(filtered, want) {
		t.Fatalf("filterAliasArgs readonly = %v, want %v", filtered, want)
	}
}

func TestKillMemberRaceInvalidationAndFailClosedCleanup(t *testing.T) {
	repo := initTempGitRepo(t)
	started := make(chan struct{})
	var turnCount int
	var tcMu sync.Mutex
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(ctx context.Context, _ NativeTurnRequest) (NativeTurnResult, error) {
			tcMu.Lock()
			turnCount++
			n := turnCount
			tcMu.Unlock()
			if n == 1 {
				close(started)
			}
			<-ctx.Done()
			return NativeTurnResult{FinalOutput: "stale output after kill"}, ctx.Err()
		},
	}
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_kill", repo, "Kill Race Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "w1", Role: "worker", Driver: DriverDeepAI, WorkspaceMode: "share",
	}); err != nil {
		t.Fatal(err)
	}

	// Grab member's workdir & token for checks.
	mgr.mu.Lock()
	mem := mgr.swarms[st.ID].state.Members["w1"]
	w1Dir := mem.WorkDir
	w1Tok := mem.MemberToken
	mgr.mu.Unlock()
	if _, ok := mgr.ValidateMemberToken(st.ID, w1Tok); !ok {
		t.Fatal("expected active member token to validate")
	}

	// Start turn 1.
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@w1 do work"); err != nil {
		t.Fatal(err)
	}
	<-started

	// Make worktree dirty: non-force KillMember must refuse WITHOUT cancelling turn 1.
	if err := os.WriteFile(filepath.Join(w1Dir, "dirty.txt"), []byte("uncommitted"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.KillMember(context.Background(), st.ID, "coordinator", "w1", false); !errors.Is(err, ErrUnmergedWork) {
		t.Fatalf("non-force kill on dirty worktree err = %v, want ErrUnmergedWork", err)
	}
	// Verify CleanupWorkspace fails closed on cancelled ctx when force=false.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if err := CleanupWorkspace(canceledCtx, &MemberState{Name: "w1", WorkspaceMode: "share", WorkDir: w1Dir}, repo, false); !errors.Is(err, ErrUnmergedWork) {
		t.Fatalf("CleanupWorkspace on cancelled ctx err = %v, want ErrUnmergedWork", err)
	}
	if _, err := os.Stat(filepath.Join(w1Dir, "dirty.txt")); err != nil {
		t.Fatalf("dirty worktree was deleted on cancelled ctx: %v", err)
	}

	// Now force-kill while concurrently spamming @w1 mentions.
	killDone := make(chan error, 1)
	go func() {
		killDone <- mgr.KillMember(context.Background(), st.ID, "coordinator", "w1", true)
	}()
	for range 10 {
		_, _ = mgr.PostMessage(st.ID, "coordinator", MainChannel, "@w1 wake during kill")
	}
	if err := <-killDone; err != nil {
		t.Fatalf("force KillMember: %v", err)
	}

	// No second turn should have been started during/after kill.
	tcMu.Lock()
	gotTurns := turnCount
	tcMu.Unlock()
	if gotTurns != 1 {
		t.Fatalf("expected exactly 1 turn (no respawn during kill), got %d", gotTurns)
	}

	// Killed member's token, PostMessage, and CheckWait must all be rejected.
	if _, ok := mgr.ValidateMemberToken(st.ID, w1Tok); ok {
		t.Fatal("killed member token must be rejected")
	}
	if _, err := mgr.PostMessage(st.ID, "w1", MainChannel, "ghost post"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("killed member PostMessage err = %v, want ErrForbidden", err)
	}
	if _, _, err := mgr.CheckWait(st.ID, "w1", 0, true); !errors.Is(err, ErrForbidden) {
		t.Fatalf("killed member CheckWait err = %v, want ErrForbidden", err)
	}
	// Stale output must not have been auto-relayed.
	snap, err := mgr.GetSnapshot(st.ID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range snap.Messages {
		if msg.Agent == "w1" {
			t.Fatalf("killed worker output was relayed to board: %+v", msg)
		}
	}
}

func TestCLISubprocessOversizedLineAndBackgroundChild(t *testing.T) {
	// Case A: single stdout line larger than 4 MiB must not deadlock or fail.
	scriptDir := t.TempDir()
	bigFile := filepath.Join(scriptDir, "big.txt")
	bigLine := strings.Repeat("a", 5*1024*1024)
	if err := os.WriteFile(bigFile, []byte(bigLine+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stdout, _, code, err := runCLISubprocess(ctx, "/bin/cat", []string{bigFile}, scriptDir, nil, nil)
	if err != nil || code != 0 {
		t.Fatalf("oversized stdout failed: code=%d err=%v", code, err)
	}
	if len(stdout) != len(bigLine) {
		t.Fatalf("oversized stdout len=%d, want %d", len(stdout), len(bigLine))
	}

	// Case B: CLI exits 0 while a background child still holds stdout open.
	// Must return promptly after cliWaitDelay rather than hanging forever.
	start := time.Now()
	bgOut, _, bgCode, bgErr := runCLISubprocess(ctx, "/bin/sh", []string{"-c", "echo ready; sleep 30 &"}, scriptDir, nil, nil)
	elapsed := time.Since(start)
	if bgErr != nil || bgCode != 0 {
		t.Fatalf("background-child CLI failed: code=%d err=%v (elapsed %s)", bgCode, bgErr, elapsed)
	}
	if strings.TrimSpace(bgOut) != "ready" {
		t.Fatalf("background-child stdout = %q, want ready", bgOut)
	}
	if elapsed > cliWaitDelay+3*time.Second {
		t.Fatalf("background-child CLI took too long: %s", elapsed)
	}
}

func TestTurnTimeoutMarksTimeoutAndAlertsCoordinator(t *testing.T) {
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(ctx context.Context, _ NativeTurnRequest) (NativeTurnResult, error) {
			<-ctx.Done()
			return NativeTurnResult{}, ctx.Err()
		},
	}
	mgr, err := NewManager(Options{
		DataDir:     t.TempDir(),
		Host:        host,
		TurnTimeout: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_to", t.TempDir(), "Timeout Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "slow", Role: "worker", Driver: DriverDeepAI,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@slow work"); err != nil {
		t.Fatal(err)
	}

	select {
	case wake := <-host.wakeCh:
		if !strings.Contains(wake, "timeout") {
			t.Fatalf("expected timeout coordinator wake, got %q", wake)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for coordinator wake after turn timeout")
	}

	snap, err := mgr.GetSnapshot(st.ID, 20, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, mv := range snap.Members {
		if mv.Name == "slow" {
			if mv.Status != StatusError || mv.ErrorKind != "timeout" {
				t.Fatalf("slow member status=%q kind=%q, want error/timeout", mv.Status, mv.ErrorKind)
			}
		}
	}
}

func TestMentionsIgnoreQuotedLines(t *testing.T) {
	direct, all, chans := MentionsOf("> @w1 earlier quote\n  > @all and @#ops\n@w2 please handle this", []string{"w1", "w2"})
	if all {
		t.Fatal("quoted @all must not trigger broadcast")
	}
	if len(chans) != 0 {
		t.Fatalf("quoted @#ops must not trigger channel mention: %v", chans)
	}
	if !slices.Equal(direct, []string{"w2"}) {
		t.Fatalf("direct mentions = %v, want [w2]", direct)
	}
}

func TestWorkerPingPongStoppedByBudgetAndResetByUser(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	doneThird := make(chan struct{})
	host := &blockingTurnHost{
		fakeHost: newFakeHost(),
		onTurn: func(_ context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
			mu.Lock()
			counts[req.MemberName]++
			c := counts[req.MemberName]
			mu.Unlock()
			if req.MemberName == "a" {
				if c == 3 {
					close(doneThird)
					return NativeTurnResult{FinalOutput: "resumed after user reset"}, nil
				}
				return NativeTurnResult{FinalOutput: "@b please check"}, nil
			}
			return NativeTurnResult{FinalOutput: "@a please revise"}, nil
		},
	}
	mgr, err := NewManager(Options{
		DataDir:        t.TempDir(),
		Host:           host,
		MaxMemberTurns: 2,
		MaxSwarmTurns:  10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_pp", t.TempDir(), "PingPong Budget", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
			Name: name, Role: "worker", Driver: DriverDeepAI,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@a start"); err != nil {
		t.Fatal(err)
	}

	// Wait for budget pause to wake coordinator.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := mgr.GetSnapshot(st.ID, 50, 0)
		if err == nil {
			for _, mv := range snap.Members {
				if mv.Name == "a" && mv.ErrorKind == "budget" {
					goto paused
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("expected worker a to pause on turn budget")

paused:
	mu.Lock()
	gotA, gotB := counts["a"], counts["b"]
	mu.Unlock()
	if gotA != 2 || gotB != 2 {
		t.Fatalf("expected ping-pong capped at a=2 b=2, got a=%d b=%d", gotA, gotB)
	}

	// A direct user post resets the turn budget so worker a can run again.
	if _, err := mgr.PostMessage(st.ID, "user", MainChannel, "@a continue once"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-doneThird:
	case <-time.After(3 * time.Second):
		t.Fatal("expected user post to reset budget and wake worker a")
	}
}
