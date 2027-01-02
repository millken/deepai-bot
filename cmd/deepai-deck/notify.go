package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/millken/deepai-deck/internal/bot"
	"github.com/millken/deepai-deck/internal/notify"
	"github.com/millken/deepai-deck/internal/swarm"
	"github.com/millken/deepai-deck/internal/wfsvc"
	"github.com/spf13/cobra"
)

// notifier is the process-wide desktop notifier (nil in ephemeral mode).
var (
	notifier        *notify.Notifier
	notifiedSwarmMu sync.Mutex
	notifiedSwarms  = map[string]struct{}{}
)

// startNotifier wires the desktop notifier to ~/.deepai/deck/notify.json and
// keeps following that file so `deepai-deck notify on|off` and the web
// switch take effect without a restart.
func startNotifier(ctx context.Context) *notify.Store {
	store := notify.NewStore(deckHome())
	notifier = notify.New(notify.Options{})
	notifier.Start(ctx)
	go func() {
		<-ctx.Done()
		notifier.Close()
	}()
	go store.Watch(ctx.Done(), 0, func(c notify.Config) {
		notifier.SetEnabled(c.Enabled)
		notifier.SetKinds(c.Kinds)
		slog.Debug("desktop notifications config", "enabled", c.Enabled, "kinds", c.Kinds)
	})
	slog.Info("desktop notifications", "enabled", notifier.Enabled(), "kinds", notifier.KindList())
	return store
}

func newNotifyCmd() *cobra.Command {
	var kinds []string
	store := notify.NewStore(deckHome())
	cmd := &cobra.Command{
		Use:   "notify",
		Short: "OS-level desktop notifications for completed turns, swarms, workflows and schedules",
	}
	apply := func(c *cobra.Command, enable bool) error {
		cfg := store.Load()
		cfg.Enabled = enable
		if c.Flags().Changed("kinds") {
			cfg.Kinds = kinds
		}
		if err := store.Save(cfg); err != nil {
			return err
		}
		state := "off"
		if enable {
			state = "on"
		}
		fmt.Printf("desktop notifications %s (kinds: %s)\n", state, strings.Join(cfg.EffectiveKinds(), ", "))
		return nil
	}
	on := &cobra.Command{Use: "on", Short: "Enable desktop notifications", RunE: func(cmd *cobra.Command, args []string) error { return apply(cmd, true) }}
	off := &cobra.Command{Use: "off", Short: "Disable desktop notifications", RunE: func(cmd *cobra.Command, args []string) error { return apply(cmd, false) }}
	test := &cobra.Command{Use: "test", Short: "Send a sample notification", RunE: func(cmd *cobra.Command, args []string) error {
		n := notify.New(notify.Options{Enabled: true})
		defer n.Close()
		if err := n.Test(); err != nil {
			return fmt.Errorf("send test notification: %w", err)
		}
		fmt.Println("test notification sent")
		return nil
	}}
	status := &cobra.Command{Use: "status", Short: "Show notification settings", Run: func(cmd *cobra.Command, args []string) {
		cfg := store.Load()
		fmt.Printf("enabled: %v\nkinds:   %s\nfile:    %s\n", cfg.Enabled, strings.Join(cfg.EffectiveKinds(), ", "), store.Path())
	}}
	for _, c := range []*cobra.Command{on, off} {
		c.Flags().StringSliceVar(&kinds, "kinds", nil, "Only these kinds: turn, schedule, workflow, swarm (default all)")
	}
	cmd.AddCommand(on, off, test, status)
	return cmd
}

// ---- event → notification mapping ----

var (
	turnEndLabel = map[bot.TurnStatus]string{
		bot.TurnCompleted: "对话完成",
		bot.TurnFailed:    "对话失败",
		bot.TurnTimedOut:  "对话超时",
		bot.TurnCancelled: "对话已取消",
	}
	runEndLabel = map[string]string{
		"completed": "定时任务完成",
		"failed":    "定时任务失败",
		"timed_out": "定时任务超时",
		"cancelled": "定时任务已取消",
	}
	wfEndLabel = map[string]string{
		"ok":        "工作流完成",
		"error":     "工作流失败",
		"timeout":   "工作流超时",
		"stalled":   "工作流停滞",
		"memory":    "工作流内存超限",
		"cancelled": "工作流已取消",
	}
)

// watchNotifyEvents subscribes to the global lifecycle bus and forwards
// terminal events to the desktop notifier. The daemon cannot know which page
// is in the foreground, so it skips nothing here; the web UI dedups its own
// in-page toasts.
func watchNotifyEvents(ctx context.Context, m *bot.Manager) {
	if notifier == nil {
		return
	}
	sub, _, _ := m.SubscribeAll(-1)
	go func() {
		defer sub.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-sub.C:
				if !ok {
					return
				}
				dispatchNotify(e)
			}
		}
	}()
}

func dispatchNotify(e bot.Event) {
	switch e.Type {
	case bot.EventTurnEnd:
		if e.Turn == nil {
			return
		}
		title := turnEndLabel[e.Turn.Status]
		if title == "" {
			return
		}
		body := e.Turn.Error
		if body == "" {
			body = e.Turn.FinalOutput
		}
		notifier.Submit("turn", title, preview(body, 160))
	case bot.EventScheduleRunFinished:
		if e.Run == nil {
			return
		}
		title, ok := runEndLabel[string(e.Run.Status)]
		if !ok {
			return
		}
		body := e.Run.Error
		if body == "" {
			body = e.Run.Output
		}
		notifier.Submit("schedule", title+"："+e.Schedule.Name, preview(body, 160))
	case bot.EventWorkflowRunFinished:
		name, outcome, errMsg := "", "", ""
		switch v := e.Workflow.(type) {
		case wfsvc.RunView:
			name, outcome, errMsg = v.Name, string(v.Outcome), v.Error
		case map[string]any:
			name, _ = v["name"].(string)
			outcome, _ = v["outcome"].(string)
			errMsg, _ = v["error"].(string)
		}
		title, ok := wfEndLabel[outcome]
		if !ok {
			return
		}
		notifier.Submit("workflow", title+"："+name, preview(errMsg, 160))
	case bot.EventSwarmUpdated:
		snap, ok := e.Swarm.(*swarm.SwarmSnapshot)
		if !ok || snap == nil || snap.ID == "" {
			return
		}
		if snap.Status != swarm.SwarmCompleted {
			notifiedSwarmMu.Lock()
			delete(notifiedSwarms, snap.ID)
			notifiedSwarmMu.Unlock()
			return
		}
		notifiedSwarmMu.Lock()
		_, already := notifiedSwarms[snap.ID]
		notifiedSwarms[snap.ID] = struct{}{}
		notifiedSwarmMu.Unlock()
		if already {
			return
		}
		body := ""
		if errs := memberErrors(snap.Members); errs > 0 {
			body = fmt.Sprintf("%d 个成员出错", errs)
		}
		notifier.Submit("swarm", "蜂群完成："+snap.Title, body)
	case bot.EventSwarmAlert:
		var a swarm.Alert
		switch v := e.Swarm.(type) {
		case swarm.Alert:
			a = v
		case *swarm.Alert:
			if v == nil {
				return
			}
			a = *v
		default:
			return
		}
		member := a.Member
		if member != "" {
			member = " @" + member
		}
		notifier.Submit("swarm", "蜂群告警："+a.Kind+member, preview(a.Text, 200))
	}
}

// preview flattens whitespace and truncates to at most max runes.
func preview(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	r := []rune(s)
	return string(r[:max]) + "…"
}

func memberErrors(members []swarm.MemberView) int {
	n := 0
	for _, m := range members {
		if m.Status == "error" {
			n++
		}
	}
	return n
}
