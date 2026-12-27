package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/millken/deepai-deck/internal/bot"
	"github.com/millken/deepai/pkg/models"
)

func TestSessionStoreDisableFindingsMigrationAndLoadMessagesRange(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "deck.db")
	db, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	// Legacy sessions table without disable_findings column.
	_, err = db.Exec(`
		CREATE TABLE schema_version (version INTEGER NOT NULL);
		INSERT INTO schema_version (version) VALUES (1);
		CREATE TABLE sessions (
			id TEXT PRIMARY KEY, user_id TEXT DEFAULT '', title TEXT NOT NULL DEFAULT '',
			model TEXT DEFAULT '', cwd TEXT DEFAULT '', source TEXT DEFAULT 'bot',
			state TEXT DEFAULT 'active', created_at REAL NOT NULL, updated_at REAL NOT NULL, metadata TEXT DEFAULT '{}'
		);
		CREATE TABLE messages (
			id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
			seq INTEGER NOT NULL, role TEXT NOT NULL, content TEXT DEFAULT '',
			tool_calls TEXT DEFAULT '[]', tool_result TEXT DEFAULT '', created_at REAL NOT NULL,
			metadata TEXT DEFAULT '{}', UNIQUE(session_id, seq)
		);
		INSERT INTO sessions (id, title, cwd, created_at, updated_at) VALUES ('legacy_s', 'Legacy', '/proj', 1, 1);
	`)
	if err != nil {
		t.Fatal(err)
	}

	st := NewSessionStore(db)
	var _ bot.MessageRangeLoader = st
	if err := st.Migrate(); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := st.Migrate(); err != nil {
		t.Fatalf("idempotent Migrate: %v", err)
	}

	df, err := st.GetSessionDisableFindings("legacy_s")
	if err != nil || df {
		t.Fatalf("GetSessionDisableFindings(legacy_s) = (%v, %v), want (false, nil)", df, err)
	}
	if err := st.SetSessionDisableFindings("legacy_s", true); err != nil {
		t.Fatal(err)
	}
	df, err = st.GetSessionDisableFindings("legacy_s")
	if err != nil || !df {
		t.Fatalf("GetSessionDisableFindings after set true = (%v, %v), want (true, nil)", df, err)
	}
	if err := st.SetSessionDisableFindings("missing", true); err == nil {
		t.Fatal("expected error for missing session")
	}

	for _, c := range []struct {
		role    models.Role
		content string
	}{
		{models.RoleHuman, "turn1-u"},
		{models.RoleAI, "turn1-a"},
		{models.RoleHuman, "turn2-u"},
		{models.RoleAI, "turn2-a"},
		{models.RoleTool, "turn2-tool"},
	} {
		if err := st.AppendMessage("legacy_s", models.Message{Role: c.role, Content: c.content}); err != nil {
			t.Fatal(err)
		}
	}
	maxSeq, err := st.MaxMessageSeq("legacy_s")
	if err != nil || maxSeq != 5 {
		t.Fatalf("MaxMessageSeq = (%d, %v), want (5, nil)", maxSeq, err)
	}
	ctx := context.Background()
	got1, err := st.LoadMessagesRange(ctx, "legacy_s", 1, 2)
	if err != nil || len(got1) != 2 || got1[0].Content != "turn1-u" || got1[1].Content != "turn1-a" {
		t.Fatalf("LoadMessagesRange(1,2) = %+v err=%v", got1, err)
	}
	got2, err := st.LoadMessagesRange(ctx, "legacy_s", 3, 5)
	if err != nil || len(got2) != 3 || got2[0].Content != "turn2-u" || got2[2].Content != "turn2-tool" {
		t.Fatalf("LoadMessagesRange(3,5) = %+v err=%v", got2, err)
	}
	if empty, err := st.LoadMessagesRange(ctx, "legacy_s", 4, 2); err != nil || len(empty) != 0 {
		t.Fatalf("inverted range = %+v err=%v, want empty", empty, err)
	}
	if empty, err := st.LoadMessagesRange(ctx, "legacy_s", 0, 0); err != nil || len(empty) != 0 {
		t.Fatalf("zero range = %+v err=%v, want empty", empty, err)
	}
}
