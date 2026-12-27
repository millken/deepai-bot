package swarm

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

type findingsRecordingHost struct {
	mu          sync.Mutex
	events      []SwarmWireEvent
	nativeFlags []bool
	wakeFlags   []bool
	wakeCh      chan bool
}

func (h *findingsRecordingHost) HasNativeModel(string) bool { return true }
func (h *findingsRecordingHost) DefaultNativeModel() string { return "m" }
func (h *findingsRecordingHost) NativeModels() []string     { return []string{"m"} }
func (h *findingsRecordingHost) RunNativeWorkerTurn(_ context.Context, req NativeTurnRequest) (NativeTurnResult, error) {
	h.mu.Lock()
	h.nativeFlags = append(h.nativeFlags, req.DisableFindings)
	h.mu.Unlock()
	return NativeTurnResult{FinalOutput: "@coordinator [done] checked", Steps: 1}, nil
}
func (h *findingsRecordingHost) WakeCoordinator(ctx context.Context, _, _, _ string) error {
	df := findings.DisableFindingsFromContext(ctx)
	h.mu.Lock()
	h.wakeFlags = append(h.wakeFlags, df)
	h.mu.Unlock()
	select {
	case h.wakeCh <- df:
	default:
	}
	return nil
}
func (h *findingsRecordingHost) PublishSwarmEvent(_, _ string, evt SwarmWireEvent) {
	h.mu.Lock()
	h.events = append(h.events, evt)
	h.mu.Unlock()
}

func TestSwarmDisableFindingsMonotonicAndCompletedEdgeOnce(t *testing.T) {
	host := &findingsRecordingHost{wakeCh: make(chan bool, 8)}
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	workDir := t.TempDir()
	// Start false, then monotonically taint to true via swarm tool ctx.
	st, err := mgr.EnsureSwarm("default", "sess_df", workDir, "Edge Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if st.DisableFindings {
		t.Fatal("expected initial DisableFindings=false")
	}
	toolsList := mgr.ToolsForMember(st.ID, "coordinator")
	_, err = toolsList[0].Handler(findings.WithDisableFindings(context.Background(), true), models.ToolCall{
		ID: "c1", Name: "swarm", Arguments: map[string]any{"action": "title", "title": "Updated"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Calling EnsureSwarm with false must NOT clear DisableFindings.
	st2, err := mgr.EnsureSwarm("default", "sess_df", workDir, "Edge Test", false)
	if err != nil {
		t.Fatal(err)
	}
	if !st2.DisableFindings {
		t.Fatal("DisableFindings was cleared by EnsureSwarm(..., false)")
	}

	// Add a reviewer and have it post once (wakes coordinator with DisableFindings=true).
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{
		Name: "rev", Role: "reviewer", Driver: DriverDeepAI, Permission: PermReadOnly,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "rev", MainChannel, "@coordinator found issue"); err != nil {
		t.Fatal(err)
	}
	select {
	case df := <-host.wakeCh:
		if !df {
			t.Fatal("WakeCoordinator did not receive DisableFindings=true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WakeCoordinator")
	}

	// Post [done] (completes swarm) then call FinishSwarm and CompleteIfIdle again:
	// CompletedEdge must fire EXACTLY once and carry HasReviewerPost=true.
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "[done] all set"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.FinishSwarm(st.ID, "already done"); err != nil {
		t.Fatal(err)
	}
	if mgr.CompleteIfIdle(st.ID) {
		t.Fatal("CompleteIfIdle should return false on already-completed swarm")
	}

	host.mu.Lock()
	edges := 0
	for _, ev := range host.events {
		if ev.CompletedEdge {
			edges++
			if !ev.HasReviewerPost || !ev.DisableFindings {
				t.Fatalf("unexpected completed edge event: %+v", ev)
			}
		}
	}
	host.mu.Unlock()
	if edges != 1 {
		t.Fatalf("CompletedEdge count = %d, want 1", edges)
	}

	// RunNativeWorkerTurn also receives DisableFindings=true.
	if _, err := mgr.PostMessage(st.ID, "coordinator", MainChannel, "@rev please verify"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		host.mu.Lock()
		n := len(host.nativeFlags)
		host.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if len(host.nativeFlags) == 0 || !host.nativeFlags[0] {
		t.Fatalf("nativeFlags = %+v, want [true]", host.nativeFlags)
	}
}
