package notify

import (
	"context"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

type recorder struct {
	mu   sync.Mutex
	cmds []string
}

func (r *recorder) command(title, body string) *exec.Cmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cmds = append(r.cmds, title+"|"+body)
	return exec.Command("true")
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.cmds...)
}

func waitCmds(t *testing.T, r *recorder, want int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := r.snapshot(); len(got) >= want {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	return r.snapshot()
}

func TestDisabledDropsEverything(t *testing.T) {
	rec := &recorder{}
	n := New(Options{Enabled: false, Command: rec.command})
	n.Start(context.Background())
	defer n.Close()
	n.Submit("turn", "t", "b")
	time.Sleep(50 * time.Millisecond)
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("disabled notifier delivered %v", got)
	}
}

func TestKindFilterAndToggle(t *testing.T) {
	rec := &recorder{}
	n := New(Options{Enabled: true, Kinds: []string{"swarm"}, Command: rec.command})
	n.Start(context.Background())
	defer n.Close()

	n.Submit("turn", "turn-title", "")
	if got := waitCmds(t, rec, 1); len(got) != 0 {
		t.Fatalf("turn should be filtered, got %v", got)
	}

	n.SetEnabled(false)
	n.Submit("swarm", "swarm-title", "")
	time.Sleep(50 * time.Millisecond)
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("swarm after disable delivered %v", got)
	}

	n.SetEnabled(true)
	n.Submit("swarm", "swarm-title", "")
	got := waitCmds(t, rec, 1)
	if len(got) != 1 || !strings.HasPrefix(got[0], "swarm-title|") {
		t.Fatalf("swarm should deliver, got %v", got)
	}
}

func TestBurstCollapsesIntoOne(t *testing.T) {
	rec := &recorder{}
	n := New(Options{Enabled: true, MinQuiet: 30 * time.Millisecond, Command: rec.command})
	n.Start(context.Background())
	defer n.Close()

	n.Submit("turn", "a", "body-a")
	n.Submit("turn", "b", "body-b")
	n.Submit("workflow", "c", "body-c")

	got := waitCmds(t, rec, 1)
	if len(got) != 1 {
		t.Fatalf("burst should collapse to 1, got %d: %v", len(got), got)
	}
	if !strings.Contains(got[0], "…另有 2 条完成") {
		t.Fatalf("collapsed body missing summary: %q", got[0])
	}
}

func TestSanitize(t *testing.T) {
	cases := []struct{ in, want string }{
		{"plain", "plain"},
		{"line\nbreak", "line\nbreak"},
		{"ctrl\x00char\x1b", "ctrlchar"},
		{"tab\there", "tabhere"},
	}
	for _, c := range cases {
		if got := sanitize(c.in); got != c.want {
			t.Errorf("sanitize(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestAppleScriptQuotingIsRoundTrippable(t *testing.T) {
	cases := []string{
		`plain`,
		`say "hi"`,
		`back\slash`,
		"both \\\"and\"",
		"line\nbreak",
		"ctrl\x00char\x1b",
	}
	for _, in := range cases {
		q := quote(sanitize(in))
		if !strings.HasPrefix(q, `"`) || !strings.HasSuffix(q, `"`) {
			t.Errorf("quote(%q) = %q: must be wrapped in double quotes", in, q)
		}
		// Every unescaped quote must be a delimiter: count quote runs.
		if bad := unescapedQuote(q[1 : len(q)-1]); bad != -1 {
			t.Errorf("quote(%q) = %q: unescaped quote at %d", in, q, bad)
		}
	}
}

// unescapedQuote returns the index of the first `"` not preceded by an odd
// number of backslashes, or -1.
func unescapedQuote(s string) int {
	bs := 0
	for i, r := range s {
		if r == '\\' {
			bs++
			continue
		}
		if r == '"' && bs%2 == 0 {
			return i
		}
		bs = 0
	}
	return -1
}

func TestWindowsToastEscapesXML(t *testing.T) {
	ps := windowsToast(`<b>&'x'`, `"q"`)
	for _, want := range []string{"&lt;b&gt;&amp;&apos;x&apos;", "&quot;q&quot;"} {
		if !strings.Contains(ps, want) {
			t.Errorf("toast script missing %q:\n%s", want, ps)
		}
	}
	if strings.Contains(ps, `<b>`) {
		t.Errorf("raw <b> leaked into toast script:\n%s", ps)
	}
	// A literal ' in the input is already &apos;, so no PS doubling needed;
	// but a bare ' passed straight through toPS must still be doubled.
	if got := toPS("it's"); got != "'it''s'" {
		t.Errorf("toPS = %q, want 'it''s'", got)
	}
}
