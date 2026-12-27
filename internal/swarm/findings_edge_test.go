package swarm

import (
	"context"
	"testing"
	"time"
)

func TestReopenedSwarmDoesNotRefireOldReviewerPost(t *testing.T) {
	host := &findingsRecordingHost{wakeCh: make(chan bool, 4)}
	mgr, err := NewManager(Options{DataDir: t.TempDir(), Host: host, StallThreshold: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	st, err := mgr.EnsureSwarm("default", "sess_reopen", t.TempDir(), "Reopen", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{Name: "rev", Role: "reviewer", Driver: DriverDeepAI}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PostMessage(st.ID, "rev", MainChannel, "found pre-existing issue"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.FinishSwarmAs(st.ID, "coordinator", "done 1"); err != nil {
		t.Fatal(err)
	}

	// Reopen via AddMember and complete again with no new reviewer post.
	if _, err := mgr.AddMember(context.Background(), st.ID, AddMemberRequest{Name: "w2", Role: "worker", Driver: DriverDeepAI}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.FinishSwarmAs(st.ID, "coordinator", "done 2"); err != nil {
		t.Fatal(err)
	}

	host.mu.Lock()
	defer host.mu.Unlock()
	var edgeWithReviewer int
	for _, ev := range host.events {
		if ev.CompletedEdge && ev.HasReviewerPost {
			edgeWithReviewer++
		}
	}
	if edgeWithReviewer != 1 {
		t.Fatalf("expected CompletedEdge+HasReviewerPost=1 across reopen without new reviewer post, got %d", edgeWithReviewer)
	}
}
