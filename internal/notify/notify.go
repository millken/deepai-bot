// Package notify delivers OS-level desktop notifications from the daemon so
// completion alerts arrive even when the web console is closed.
package notify

import (
	"context"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Options control which terminal events reach the desktop.
type Options struct {
	// Enabled is the master switch (persisted by the caller).
	Enabled bool
	// Kinds lists event kinds to deliver: turn, schedule, workflow, swarm.
	// Empty means all.
	Kinds []string
	// MinQuiet spaces consecutive notifications; bursts are collapsed into
	// one "N more" line. Zero means 2s.
	MinQuiet time.Duration
	// Command overrides the platform sender (tests).
	Command func(title, body string) *exec.Cmd
}

// Notifier fans completion events out to the OS notification center.
type Notifier struct {
	opts   Options
	mu     sync.Mutex
	queued []event
	last   time.Time
	timer  *time.Timer
	wake   chan struct{}
	closed chan struct{}
	once   sync.Once
}

type event struct {
	kind  string
	title string
	body  string
}

// New builds a notifier; call Start to begin delivering.
func New(opts Options) *Notifier {
	if opts.MinQuiet <= 0 {
		opts.MinQuiet = 2 * time.Second
	}
	return &Notifier{opts: opts, wake: make(chan struct{}, 1), closed: make(chan struct{})}
}

// Enabled reports whether the master switch is on.
func (n *Notifier) Enabled() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.opts.Enabled
}

// SetEnabled toggles delivery without restarting the worker.
func (n *Notifier) SetEnabled(b bool) {
	n.mu.Lock()
	n.opts.Enabled = b
	n.mu.Unlock()
}

// SetKinds replaces the kind filter (empty = all).
func (n *Notifier) SetKinds(kinds []string) {
	n.mu.Lock()
	n.opts.Kinds = append([]string(nil), kinds...)
	n.mu.Unlock()
}

// KindList returns the active kind filter (empty = all).
func (n *Notifier) KindList() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.opts.Kinds...)
}

// KindAllowed reports whether events of this kind should notify.
func (n *Notifier) KindAllowed(kind string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return kindAllowed(n.opts.Kinds, kind)
}

func kindAllowed(kinds []string, kind string) bool {
	if len(kinds) == 0 {
		return true
	}
	for _, k := range kinds {
		if k == kind {
			return true
		}
	}
	return false
}

// Submit enqueues a notification; it never blocks the event bus.
func (n *Notifier) Submit(kind, title, body string) {
	n.mu.Lock()
	if !n.opts.Enabled || !kindAllowed(n.opts.Kinds, kind) || len(n.queued) >= 100 {
		n.mu.Unlock()
		return
	}
	n.queued = append(n.queued, event{kind, title, body})
	n.mu.Unlock()
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// Start launches the delivery worker; Close stops it.
func (n *Notifier) Start(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-n.closed:
				return
			case <-n.wake:
				n.flush()
			}
		}
	}()
}

func (n *Notifier) Close() { n.once.Do(func() { close(n.closed) }) }

// flush delivers the oldest queued event; if more arrived while it waited,
// they are appended as "…and N more" instead of firing separately.
func (n *Notifier) flush() {
	n.mu.Lock()
	if len(n.queued) == 0 {
		n.mu.Unlock()
		return
	}
	if wait := n.opts.MinQuiet - time.Since(n.last); wait > 0 {
		n.mu.Unlock()
		time.Sleep(wait)
		n.mu.Lock()
	}
	ev := n.queued[0]
	rest := n.queued[1:]
	n.queued = nil
	n.last = time.Now()
	n.mu.Unlock()

	if len(rest) > 0 {
		ev.body = strings.TrimSpace(ev.body + "\n…另有 " + strconv.Itoa(len(rest)) + " 条完成")
	}
	if n.opts.Command != nil {
		_ = n.opts.Command(ev.title, ev.body).Run()
		return
	}
	if cmd := platformCommand(ev.title, ev.body); cmd != nil {
		_ = cmd.Run()
	}
}

// Test delivers one sample notification and reports whether the sender ran.
func (n *Notifier) Test() error {
	if n.opts.Command != nil {
		return n.opts.Command("DeepAI Deck", "系统通知已开启").Run()
	}
	cmd := platformCommand("DeepAI Deck", "系统通知已开启")
	if cmd == nil {
		return errUnsupported(runtime.GOOS)
	}
	return cmd.Run()
}

type unsupportedErr string

func (e unsupportedErr) Error() string { return "desktop notifications unsupported on " + string(e) }

func errUnsupported(goos string) error { return unsupportedErr(goos) }

func platformCommand(title, body string) *exec.Cmd {
	title = sanitize(title)
	body = sanitize(body)
	switch runtime.GOOS {
	case "darwin":
		// %q yields a Go string literal; only the escapes AppleScript shares
		// with Go (\\ and \") survive sanitize, and \n is passed through as a
		// literal newline inside the quoted literal, which osascript accepts.
		return exec.Command("osascript", "-e",
			"display notification "+quote(body)+" with title "+quote(title)+" sound name \"default\"")
	case "linux":
		return exec.Command("notify-send", "-a", "DeepAI Deck", "-u", "normal", title, body)
	case "windows":
		return exec.Command("powershell", "-NoProfile", "-NonInteractive", "-Command", windowsToast(title, body))
	}
	return nil
}

// sanitize strips control characters except newline so a model's output can
// never break out of the platform quoting.
func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r >= 0x20 {
			return r
		}
		return -1
	}, s)
}

func quote(s string) string {
	const q = `"`
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, q, `\"`)
	return q + s + q
}

func toPS(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func windowsToast(title, body string) string {
	xml := `<toast><visual><binding template="ToastGeneric"><text>` + escapeXML(title) +
		`</text><text>` + escapeXML(body) + `</text></binding></visual></toast>`
	return "$ErrorActionPreference='Stop';" +
		"[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] | Out-Null;" +
		"[Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] | Out-Null;" +
		"$x = New-Object Windows.Data.Xml.Dom.XmlDocument; $x.LoadXml(" + toPS(xml) + ");" +
		"[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier('DeepAI Deck').Show([Windows.UI.Notifications.ToastNotification]::new($x))"
}

func escapeXML(s string) string {
	return strings.NewReplacer(`&`, `&amp;`, `<`, `&lt;`, `>`, `&gt;`, `'`, `&apos;`, `"`, `&quot;`).Replace(s)
}
