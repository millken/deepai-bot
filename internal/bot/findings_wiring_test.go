package bot

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai-deck/internal/schedule"
	"github.com/millken/deepai-deck/internal/swarm"
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/agent"
	"github.com/millken/deepai/pkg/llm"
	"github.com/millken/deepai/pkg/models"
	"github.com/millken/deepai/pkg/skill"
	"github.com/millken/deepai/pkg/tools"
	"github.com/millken/deepai/pkg/workflow"
)

type spyFindingsTap struct {
	mu      sync.Mutex
	turns   []findings.EventRef
	swarms  []findings.EventRef
	wfs     []findings.EventRef
	scheds  []findings.EventRef
	onTurn  func(findings.EventRef)
	turnCh  chan findings.EventRef
	schedCh chan findings.EventRef
	wfCh    chan findings.EventRef
	swarmCh chan findings.EventRef
}

func newSpyFindingsTap() *spyFindingsTap {
	return &spyFindingsTap{
		turnCh:  make(chan findings.EventRef, 16),
		schedCh: make(chan findings.EventRef, 16),
		wfCh:    make(chan findings.EventRef, 16),
		swarmCh: make(chan findings.EventRef, 16),
	}
}

func (s *spyFindingsTap) OnTurnSettled(ev findings.EventRef) {
	if s.onTurn != nil {
		s.onTurn(ev)
	}
	s.mu.Lock()
	s.turns = append(s.turns, ev)
	s.mu.Unlock()
	select {
	case s.turnCh <- ev:
	default:
	}
}

func (s *spyFindingsTap) OnSwarmEvent(ev findings.EventRef) {
	s.mu.Lock()
	s.swarms = append(s.swarms, ev)
	s.mu.Unlock()
	select {
	case s.swarmCh <- ev:
	default:
	}
}

func (s *spyFindingsTap) OnWorkflowFinished(ev findings.EventRef) {
	s.mu.Lock()
	s.wfs = append(s.wfs, ev)
	s.mu.Unlock()
	select {
	case s.wfCh <- ev:
	default:
	}
}

func (s *spyFindingsTap) OnScheduleFinished(ev findings.EventRef) {
	s.mu.Lock()
	s.scheds = append(s.scheds, ev)
	s.mu.Unlock()
	select {
	case s.schedCh <- ev:
	default:
	}
}

type scriptedRuntime struct {
	mu     sync.Mutex
	runFn  func(ctx context.Context, in TurnInput) (*TurnOutput, error)
	inputs []TurnInput
}

func (r *scriptedRuntime) Info() Info {
	return Info{Models: []ModelInfo{{Name: "fake"}}, DefaultModel: "fake"}
}
func (r *scriptedRuntime) DefaultModel() string   { return "fake" }
func (r *scriptedRuntime) HasModel(a string) bool { return a == "fake" }
func (r *scriptedRuntime) NewConversation(string) (Conversation, error) {
	return &scriptedConv{rt: r}, nil
}

type scriptedConv struct{ rt *scriptedRuntime }

func (c *scriptedConv) Close() error { return nil }
func (c *scriptedConv) RunTurn(ctx context.Context, in TurnInput) (*TurnOutput, error) {
	c.rt.mu.Lock()
	c.rt.inputs = append(c.rt.inputs, in)
	fn := c.rt.runFn
	c.rt.mu.Unlock()
	return fn(ctx, in)
}

type promptCaptureProvider struct {
	mu      sync.Mutex
	prompts []string
	tools   [][]string
}

func (p *promptCaptureProvider) Chat(context.Context, llm.ChatRequest) (llm.ChatResponse, error) {
	return llm.ChatResponse{}, nil
}

func (p *promptCaptureProvider) Stream(_ context.Context, req llm.ChatRequest) (<-chan llm.StreamChunk, error) {
	sys := req.SystemPrompt
	if sys == "" && len(req.Messages) > 0 && req.Messages[0].Role == models.RoleSystem {
		sys = req.Messages[0].Content
	}
	var names []string
	for _, tool := range req.Tools {
		names = append(names, tool.Name)
	}
	p.mu.Lock()
	p.prompts = append(p.prompts, sys)
	p.tools = append(p.tools, names)
	p.mu.Unlock()

	ch := make(chan llm.StreamChunk, 1)
	ch <- llm.StreamChunk{Delta: "ok", Stop: "stop", Done: true}
	close(ch)
	return ch, nil
}

func TestAgentRuntimeDynamicProjectSkillHotLoadAndMetrics(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	projDir := t.TempDir()
	prov := &promptCaptureProvider{}
	modelReg := llm.NewSingleModelRegistry("test", "m", "")
	modelReg.InjectProvider("test", "", "", prov)

	rt, err := NewAgentRuntime(AgentRuntimeConfig{
		Models:         modelReg,
		Tools:          tools.NewRegistry(),
		BaseSkills:     skill.NewRegistry(),
		SandboxBaseDir: t.TempDir(),
		WorkDir:        t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	conv, err := rt.NewConversation("sess_skill")
	if err != nil {
		t.Fatal(err)
	}
	defer conv.Close()

	baseMsg := []models.Message{{ID: "m1", Role: models.RoleHuman, Content: "hi"}}
	if _, err := conv.RunTurn(context.Background(), TurnInput{
		SessionID: "sess_skill", TurnID: "t1", Model: "default", WorkDir: projDir,
		Messages: baseMsg, Emit: func(Event) {},
	}); err != nil {
		t.Fatal(err)
	}

	// Create a project skill between turn 1 and turn 2.
	skillDir := filepath.Join(projDir, ".deepai", "skills", "proj-gotcha")
	if err := os.MkdirAll(skillDir, 0o700); err != nil {
		t.Fatal(err)
	}
	skillMD := "---\nname: proj-gotcha\ndescription: Always run make gen before tests\n---\n\nRun make gen first.\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skillMD), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := conv.RunTurn(context.Background(), TurnInput{
		SessionID: "sess_skill", TurnID: "t2", Model: "default", WorkDir: projDir,
		Messages: baseMsg, Emit: func(Event) {},
	}); err != nil {
		t.Fatal(err)
	}
	// IsolatedPrompt must not load project skills.
	if _, err := conv.RunTurn(context.Background(), TurnInput{
		SessionID: "sess_skill", TurnID: "t3", Model: "default", WorkDir: projDir,
		Extensions: BotExtensions{IsolatedPrompt: true},
		Messages:   baseMsg, Emit: func(Event) {},
	}); err != nil {
		t.Fatal(err)
	}

	prov.mu.Lock()
	defer prov.mu.Unlock()
	if len(prov.prompts) != 3 {
		t.Fatalf("got %d LLM calls, want 3", len(prov.prompts))
	}
	if strings.Contains(prov.prompts[0], "proj-gotcha") {
		t.Fatalf("turn 1 unexpectedly contained proj-gotcha")
	}
	if !strings.Contains(prov.prompts[1], "proj-gotcha") {
		t.Fatalf("turn 2 did not hot-load proj-gotcha into system prompt: %q", prov.prompts[1])
	}
	if strings.Contains(prov.prompts[2], "proj-gotcha") {
		t.Fatalf("isolated turn 3 unexpectedly loaded proj-gotcha")
	}
}

func TestAgentRuntimeCollectsToolMetrics(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	prov := &toolCallProvider{}
	modelReg := llm.NewSingleModelRegistry("test", "m", "")
	modelReg.InjectProvider("test", "", "", prov)

	reg := tools.NewRegistry()
	if err := reg.Register(models.Tool{
		Name: "stubborn",
		Handler: func(_ context.Context, call models.ToolCall) (models.ToolResult, error) {
			return models.ToolResult{CallID: call.ID, ToolName: call.Name, Status: models.CallStatusFailed, Error: "nope"}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	rt, err := NewAgentRuntime(AgentRuntimeConfig{
		Models: modelReg, Tools: reg, SandboxBaseDir: t.TempDir(), WorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	conv, err := rt.NewConversation("sess_metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer conv.Close()

	out, err := conv.RunTurn(context.Background(), TurnInput{
		SessionID: "sess_metrics", TurnID: "t1", Model: "default",
		Messages: []models.Message{{ID: "m1", Role: models.RoleHuman, Content: "run"}},
		Emit:     func(Event) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.ToolMetrics) != 1 || out.ToolMetrics[0].ToolName != "stubborn" || out.ToolMetrics[0].Status != "failed" {
		t.Fatalf("unexpected ToolMetrics: %+v", out.ToolMetrics)
	}
}

func TestManagerBlockedTapDoesNotDelayTurnEnd(t *testing.T) {
	tap := newSpyFindingsTap()
	entered := make(chan struct{})
	release := make(chan struct{})
	tap.onTurn = func(findings.EventRef) {
		close(entered)
		<-release
	}
	rt := &scriptedRuntime{
		runFn: func(_ context.Context, in TurnInput) (*TurnOutput, error) {
			msgs := append(append([]models.Message(nil), in.Messages...), models.Message{
				ID: "ai_1", Role: models.RoleAI, Content: "done",
			})
			return &TurnOutput{Messages: msgs, FinalOutput: "done"}, nil
		},
	}
	m, err := NewManager(Options{Runtime: rt, Store: NewMemoryStore(), FindingsTap: tap, IdleTimeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close(context.Background()) }()
	defer close(release)

	sess, err := m.CreateSession(CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	sub, _, _, err := m.Subscribe(sess.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	turn, err := m.Send(sess.ID, SendRequest{Content: "hello"})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.After(500 * time.Millisecond)
	gotEnd := false
	for !gotEnd {
		select {
		case evt := <-sub.C:
			if evt.Type == EventTurnEnd {
				gotEnd = true
			}
		case <-deadline:
			t.Fatal("EventTurnEnd was blocked by slow FindingsTap")
		}
	}
	select {
	case <-turn.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("turn.Done() was blocked by slow FindingsTap")
	}
	select {
	case <-entered:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected FindingsTap.OnTurnSettled to be called")
	}
}

func TestManagerTapSteerMidTurnSideHintMetricsAndExactSeqRange(t *testing.T) {
	tap := newSpyFindingsTap()
	store := NewMemoryStore()
	callNum := 0
	rt := &scriptedRuntime{
		runFn: func(_ context.Context, in TurnInput) (*TurnOutput, error) {
			callNum++
			if callNum == 1 {
				in.Emit(Event{Type: EventSteerApplied, SteerID: "st_1", Text: "use make test"})
				msgs := append(append([]models.Message(nil), in.Messages...),
					models.Message{ID: "ai_mid", Role: models.RoleAI, Content: "顺便发现 internal/foo.go:42 未加锁，不在本次范围"},
					models.Message{ID: "ai_final", Role: models.RoleAI, Content: "已修复主问题。"},
				)
				return &TurnOutput{
					Messages:    msgs,
					FinalOutput: "已修复主问题。",
					ToolMetrics: []agent.ToolResultMetric{
						{ToolName: "bash", Status: "failed", ArgsHash: "hash123", Path: ""},
						{ToolName: "edit_file", Status: "completed", Path: "internal/foo.go", ArgsHash: "hash456"},
					},
				}, nil
			}
			msgs := append(append([]models.Message(nil), in.Messages...),
				models.Message{ID: "ai_2", Role: models.RoleAI, Content: "turn two reply"},
			)
			return &TurnOutput{Messages: msgs, FinalOutput: "turn two reply"}, nil
		},
	}
	m, err := NewManager(Options{Runtime: rt, Store: store, FindingsTap: tap, IdleTimeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close(context.Background()) }()

	sess, err := m.CreateSession(CreateSessionRequest{WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t1, err := m.Send(sess.ID, SendRequest{Content: "turn one"})
	if err != nil {
		t.Fatal(err)
	}
	<-t1.Done()
	t2, err := m.Send(sess.ID, SendRequest{Content: "turn two"})
	if err != nil {
		t.Fatal(err)
	}
	<-t2.Done()

	ev1 := <-tap.turnCh
	ev2 := <-tap.turnCh
	if !ev1.HadSteer {
		t.Fatal("ev1.HadSteer = false, want true")
	}
	if !ev1.SideHintLikely {
		t.Fatal("ev1.SideHintLikely = false, want true from mid-turn RoleAI message")
	}
	if len(ev1.Metrics) != 2 || ev1.Metrics[0].TargetKey != "hash123" || ev1.Metrics[1].TargetKey != "internal/foo.go" {
		t.Fatalf("unexpected summarized metrics: %+v", ev1.Metrics)
	}
	if ev2.HadSteer || ev2.SideHintLikely {
		t.Fatalf("ev2 unexpectedly flagged: %+v", ev2)
	}
	// Load turn 1 slice AFTER turn 2 persisted; must not bleed into turn 2.
	slice1, err := store.LoadMessagesRange(context.Background(), sess.ID, ev1.MsgSeqStart, ev1.MsgSeqEnd)
	if err != nil {
		t.Fatal(err)
	}
	if len(slice1) != 3 || slice1[0].Content != "turn one" || slice1[2].Content != "已修复主问题。" {
		t.Fatalf("turn 1 range [%d,%d] = %+v", ev1.MsgSeqStart, ev1.MsgSeqEnd, slice1)
	}
	slice2, err := store.LoadMessagesRange(context.Background(), sess.ID, ev2.MsgSeqStart, ev2.MsgSeqEnd)
	if err != nil {
		t.Fatal(err)
	}
	if len(slice2) != 2 || slice2[0].Content != "turn two" || slice2[1].Content != "turn two reply" {
		t.Fatalf("turn 2 range [%d,%d] = %+v", ev2.MsgSeqStart, ev2.MsgSeqEnd, slice2)
	}
}

func TestDisableFindingsPropagationQueueUnconsumedSteerAndChain(t *testing.T) {
	tap := newSpyFindingsTap()
	store := NewMemoryStore()
	turn1Started := make(chan struct{})
	turn1Release := make(chan struct{})
	var mu sync.Mutex
	var ctxFlags []bool
	var inFlags []bool
	rt := &scriptedRuntime{
		runFn: func(ctx context.Context, in TurnInput) (*TurnOutput, error) {
			mu.Lock()
			ctxFlags = append(ctxFlags, findings.DisableFindingsFromContext(ctx))
			inFlags = append(inFlags, in.DisableFindings)
			mu.Unlock()
			if in.Messages[len(in.Messages)-1].Content == "first" {
				close(turn1Started)
				<-turn1Release
			}
			msgs := append(append([]models.Message(nil), in.Messages...), models.Message{
				ID: "ai_" + in.TurnID, Role: models.RoleAI, Content: "ok",
			})
			return &TurnOutput{Messages: msgs, FinalOutput: "ok"}, nil
		},
	}
	m, err := NewManager(Options{Runtime: rt, Store: store, FindingsTap: tap, IdleTimeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close(context.Background()) }()

	// 1. Permanent DisableFindings turn propagates through unconsumed steer promotion and queue.
	sess, err := m.CreateSession(CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t1, err := m.SendWithOptions(sess.ID, SendRequest{Content: "first"}, SendOptions{DisableFindings: true})
	if err != nil {
		t.Fatal(err)
	}
	<-turn1Started
	if _, err := m.SubmitForBot(DefaultBotID, sess.ID, SendRequest{Content: "steered", Mode: SendModeSteer}, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.SubmitForBot(DefaultBotID, sess.ID, SendRequest{Content: "queued", Mode: SendModeQueue}, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	close(turn1Release)
	<-t1.Done()
	// Wait for promoted steer + queued turn to settle.
	for i := 0; i < 3; i++ {
		select {
		case ev := <-tap.turnCh:
			if !ev.DisableFindings {
				t.Fatalf("turn %d expected DisableFindings=true, got %+v", i, ev)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for turn %d", i)
		}
	}
	df, err := store.GetSessionDisableFindings(sess.ID)
	if err != nil || !df {
		t.Fatalf("session disable_findings = %v, %v; want true", df, err)
	}
	mu.Lock()
	for i := range ctxFlags {
		if !ctxFlags[i] || !inFlags[i] {
			t.Fatalf("turn %d ctx=%v in=%v; want true,true", i, ctxFlags[i], inFlags[i])
		}
	}
	mu.Unlock()

	// 2. Schedule TriggerChain: disabled run A -> ordinary schedule B must NOT taint B's session.
	workDir := t.TempDir()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "deck.db")+"?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schStore := schedule.NewSQLiteStoreForDir(db, workDir)
	if err := schStore.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	obs := &scheduleObserver{m: m, last: map[string]schedule.RunStatus{}, meta: map[string]scheduleMeta{}}
	disp := NewScheduleDispatcher(m, nil)
	svc, err := schedule.NewService(schStore, schedule.Config{WorkDir: workDir}, schedule.WithObserver(obs))
	if err != nil {
		t.Fatal(err)
	}
	svc.SetDispatcher(disp)
	disp.svc = svc
	obs.svc = svc
	defer disp.wg.Wait()

	schB, err := svc.Create(context.Background(), schedule.CreateInput{
		BotID:   DefaultBotID,
		Name:    "ordinary-b",
		Prompt:  "ordinary run",
		Trigger: schedule.Trigger{Type: schedule.TriggerInterval, Every: "1h"},
		Options: schedule.Options{SessionMode: schedule.SessionDedicated},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Fire B with an inherited chain Run (run.DisableFindings=true, schB.Options.DisableFindings=false).
	chainRun := schedule.Run{
		ID: "run_chain_b", ScheduleID: schB.ID, Seq: 1, Trigger: schedule.FireChain,
		ScheduledFor: time.Now().UTC(), Status: schedule.RunPending, WorkDir: workDir, DisableFindings: true,
	}
	if err := schStore.InsertRun(context.Background(), chainRun); err != nil {
		t.Fatal(err)
	}
	sessB, _, err := disp.Fire(context.Background(), schB, chainRun)
	if err != nil {
		t.Fatal(err)
	}
	evChain := <-tap.turnCh
	if !evChain.DisableFindings {
		t.Fatalf("chained run B expected DisableFindings=true, got %+v", evChain)
	}
	if tainted, _ := store.GetSessionDisableFindings(sessB); tainted {
		t.Fatalf("ordinary schedule B session %s was permanently tainted by TriggerChain", sessB)
	}
	// Subsequent ordinary run on B must have DisableFindings=false.
	schB.SessionID = sessB
	normalRun := schedule.Run{
		ID: "run_normal_b", ScheduleID: schB.ID, Seq: 2, Trigger: schedule.FireTimer,
		ScheduledFor: time.Now().UTC(), Status: schedule.RunPending, WorkDir: workDir, DisableFindings: false,
	}
	if err := schStore.InsertRun(context.Background(), normalRun); err != nil {
		t.Fatal(err)
	}
	if _, _, err := disp.Fire(context.Background(), schB, normalRun); err != nil {
		t.Fatal(err)
	}
	evNormal := <-tap.turnCh
	if evNormal.DisableFindings {
		t.Fatalf("subsequent ordinary run B expected DisableFindings=false, got %+v", evNormal)
	}
	// Observer forwards run.DisableFindings & run.WorkDir without querying Service.Get.
	disp.wg.Wait()
	for len(tap.schedCh) > 0 {
		<-tap.schedCh
	}
	obs.RunChanged(schedule.Run{
		ID: "run_obs", ScheduleID: schB.ID, Status: schedule.RunFailed,
		WorkDir: workDir, DisableFindings: true,
	})
	sev := <-tap.schedCh
	if sev.RunID != "run_obs" || !sev.DisableFindings || sev.WorkDir != workDir || sev.ScheduleStatus != string(schedule.RunFailed) {
		t.Fatalf("unexpected schedule tap event: %+v", sev)
	}
	// WorkflowOnEvent forwards DisableFindings & Outcome.
	WorkflowOnEvent(m)(wfsvc.WireEvent{
		Kind: wfsvc.EventRunFinished,
		Payload: wfsvc.RunView{
			RunID: "wf_1", WorkDir: workDir, Outcome: workflow.OutcomeTimeout, DisableFindings: true,
		},
	})
	wev := <-tap.wfCh
	if !wev.DisableFindings || wev.WorkflowOutcome != "timeout" || wev.WorkDir != workDir {
		t.Fatalf("unexpected workflow tap event: %+v", wev)
	}
	// SwarmHost.PublishSwarmEvent forwards CompletedEdge, HasReviewerPost, DisableFindings, ErrorKind.
	host := &SwarmHost{Manager: m}
	host.PublishSwarmEvent(DefaultBotID, sess.ID, swarm.SwarmWireEvent{
		Kind: "swarm_updated", SwarmID: "sw_1", WorkDir: workDir,
		CompletedEdge: true, HasReviewerPost: true, DisableFindings: true,
	})
	swEv := <-tap.swarmCh
	if !swEv.CompletedEdge || !swEv.HasReviewerPost || !swEv.DisableFindings {
		t.Fatalf("unexpected swarm tap event: %+v", swEv)
	}
	host.PublishSwarmEvent(DefaultBotID, sess.ID, swarm.SwarmWireEvent{
		Kind: "swarm_alert", SwarmID: "sw_1", WorkDir: workDir,
		Payload: swarm.Alert{Kind: "stall"},
	})
	swAlert := <-tap.swarmCh
	if swAlert.ErrorKind != "stall" {
		t.Fatalf("unexpected swarm alert tap event: %+v", swAlert)
	}
}
