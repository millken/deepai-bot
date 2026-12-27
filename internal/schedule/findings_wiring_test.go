package schedule

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/millken/deepai-deck/internal/findings"
	"github.com/millken/deepai/pkg/models"
)

type noopDisp struct{}

func (noopDisp) Fire(context.Context, Schedule, Run) (string, string, error) {
	return "sess_1", "turn_1", nil
}
func (noopDisp) Cancel(Run, CancelReason) error { return nil }

func TestScheduleSQLiteMigrationChainAndToolDisableFindings(t *testing.T) {
	workDir := t.TempDir()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "sched.db")+"?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	st := NewSQLiteStoreForDir(db, workDir)
	if err := st.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(st, Config{WorkDir: workDir})
	if err != nil {
		t.Fatal(err)
	}
	svc.SetDispatcher(noopDisp{})

	// Tool inherits DisableFindings from ctx on created schedule.
	tool := Tool(svc)
	ctx := findings.WithDisableFindings(context.Background(), true)
	res, err := tool.Handler(ctx, models.ToolCall{
		ID: "c1", Name: "schedule",
		Arguments: map[string]any{
			"action":  "create",
			"name":    "upstream-a",
			"prompt":  "audit",
			"trigger": map[string]any{"type": "once", "in": "1h"},
		},
	})
	if err != nil || res.Status != models.CallStatusCompleted {
		t.Fatalf("schedule tool create failed: res=%+v err=%v", res, err)
	}
	listA, err := svc.List(context.Background(), "", 10)
	if err != nil || len(listA) != 1 {
		t.Fatalf("List: %+v err=%v", listA, err)
	}
	schA := listA[0]
	if !schA.Options.DisableFindings {
		t.Fatalf("expected created schedule A to inherit DisableFindings=true")
	}

	// Downstream ordinary schedule B (DisableFindings=false) triggered on A's completion.
	schB, err := svc.Create(context.Background(), CreateInput{
		Name:    "downstream-b",
		Prompt:  "follow up {{prev.run_id}}",
		Trigger: Trigger{Type: TriggerChain, AfterScheduleID: schA.ID, OnStatus: "completed"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if schB.Options.DisableFindings {
		t.Fatal("downstream schedule B should start with DisableFindings=false")
	}

	// Trigger A and finish its run; child run for B must persist DisableFindings=true and WorkDir.
	runA, err := svc.RunNow(context.Background(), schA.ID, "req_a")
	if err != nil {
		t.Fatal(err)
	}
	if !runA.DisableFindings || runA.WorkDir != workDir {
		t.Fatalf("runA = %+v; want DisableFindings=true WorkDir=%s", runA, workDir)
	}
	if _, err := svc.FinishRun(context.Background(), runA.ID, Outcome{Status: RunCompleted}); err != nil {
		t.Fatal(err)
	}
	runsB, err := st.FindRun(context.Background(), RunFilter{ScheduleID: schB.ID, Limit: 5})
	if err != nil || len(runsB) != 1 {
		t.Fatalf("runsB = %+v err=%v; want 1 chained run", runsB, err)
	}
	if !runsB[0].DisableFindings || runsB[0].WorkDir != workDir {
		t.Fatalf("chained run B = %+v; want DisableFindings=true WorkDir=%s", runsB[0], workDir)
	}
	// Re-fetching B schedule confirms its Options.DisableFindings remains false.
	gotB, err := svc.Get(context.Background(), schB.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotB.Options.DisableFindings {
		t.Fatal("downstream schedule B options were tainted")
	}
}
