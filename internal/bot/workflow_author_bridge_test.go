package bot

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/millken/deepai/pkg/agent"
)

func TestWorkflowOnEvent_ForwardsAuthorProgress(t *testing.T) {
	m, _, _ := newTestManager(t)
	sub, _, _ := m.global.subscribe(0)
	defer sub.Close()

	WorkflowOnEvent(m)(wfsvc.WireEvent{
		Kind:    wfsvc.EventAuthorEvent,
		WorkDir: "/w",
		Payload: agent.AgentEvent{
			Type:      agent.AgentEventToolCallStart,
			ToolEvent: &agent.ToolCallEvent{ID: "t1", Name: "workflow_probe"},
		},
	})

	select {
	case evt := <-sub.C:
		if evt.Type != EventWorkflowEvent {
			t.Fatalf("event type = %s, want %s", evt.Type, EventWorkflowEvent)
		}
		wf, ok := evt.Workflow.(map[string]any)
		if !ok || wf["author"] != true || wf["work_dir"] != "/w" {
			t.Fatalf("unexpected payload: %#v", evt.Workflow)
		}
		raw, ok := wf["event"].(json.RawMessage)
		if !ok || !strings.Contains(string(raw), `"tool_call_start"`) || !strings.Contains(string(raw), "workflow_probe") {
			t.Fatalf("nested agent event not forwarded: %s", string(raw))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("author progress was not published to the global bus")
	}
}
