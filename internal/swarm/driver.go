package swarm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/millken/deepai/pkg/models"
)

const (
	DriverDeepAI   = "deepai"
	DriverClaude   = "claude"
	DriverAgy      = "agy"
	DriverCodex    = "codex"
	DriverOpenCode = "opencode"
	DriverCursor   = "cursor"

	PermReadOnly = "readonly"
	PermEdit     = "edit"
	PermFull     = "full"

	cliKillGrace          = 3 * time.Second
	cliWaitDelay          = 2 * time.Second
	maxCLIOutputBytes     = 32 * 1024 * 1024
	maxBoardMessageBytes  = 128 * 1024
	maxPromptMessageBytes = 32 * 1024
	maxInboxPromptBytes   = 192 * 1024
)

// NativeTurnRequest runs one in-process deepai/pkg/agent turn for a worker.
type NativeTurnRequest struct {
	SwarmID         string
	MemberName      string
	SessionID       string
	BotID           string
	Model           string
	Permission      string
	WorkDir         string
	WriteRoot       string
	SystemPrompt    string
	Prompt          string
	History         []models.Message
	ExtraTools      []models.Tool
	DisableFindings bool
	OnActivity      func(activity string)
}

// NativeTurnResult captures the output of one in-process worker turn.
type NativeTurnResult struct {
	Messages    []models.Message
	FinalOutput string
	Steps       int
}

// SwarmWireEvent is emitted over the app's SSE/WebSocket EventBus.
type SwarmWireEvent struct {
	Kind            string `json:"kind"` // swarm_updated | swarm_message | swarm_alert
	SwarmID         string `json:"swarm_id"`
	WorkDir         string `json:"work_dir,omitempty"`
	DisableFindings bool   `json:"disable_findings,omitempty"`
	CompletedEdge   bool   `json:"completed_edge,omitempty"`
	HasReviewerPost bool   `json:"has_reviewer_post,omitempty"`
	Payload         any    `json:"payload"`
}

// Host connects internal/swarm to internal/bot without a circular import.
type Host interface {
	HasNativeModel(alias string) bool
	DefaultNativeModel() string
	NativeModels() []string
	RunNativeWorkerTurn(ctx context.Context, req NativeTurnRequest) (NativeTurnResult, error)
	WakeCoordinator(ctx context.Context, botID, sessionID, prompt string) error
	PublishSwarmEvent(botID, coordinatorSessionID string, evt SwarmWireEvent)
}

// BotDriverChecker is optionally implemented by Host to enforce per-bot tool
// allowlist restrictions against external CLI subprocess drivers.
type BotDriverChecker interface {
	CheckBotDriverAllowed(ctx context.Context, botID, driver string) error
}

// CoordinatorHistoryProvider is optionally implemented by Host so fork="coordinator"
// can seed a newly spawned worker with the coordinator's prior exploration context.
type CoordinatorHistoryProvider interface {
	CoordinatorHistory(botID, sessionID string) []models.Message
}

type cliSpec struct {
	driver         string
	binary         string
	supportsResume bool
	supportsRO     bool
	build          func(req cliExecReq) []string
	parse          func(stdout string) (result, sessionID string, err error)
}

type cliExecReq struct {
	prompt     string
	workDir    string
	permission string
	sessionID  string
	model      string
	extraDirs  []string
}

var cliSpecs = map[string]cliSpec{
	DriverClaude: {
		driver:         DriverClaude,
		binary:         "claude",
		supportsResume: true,
		supportsRO:     true,
		build: func(req cliExecReq) []string {
			args := []string{"-p", req.prompt, "--output-format", "stream-json", "--verbose"}
			switch req.permission {
			case PermReadOnly:
				args = append(args, "--permission-mode", "plan", "--allowedTools", "Read,Grep,Glob", "--disallowedTools", "Edit,Write,NotebookEdit,Bash")
			case PermEdit:
				args = append(args, "--permission-mode", "acceptEdits")
			case PermFull:
				args = append(args, "--permission-mode", "bypassPermissions")
			}
			for _, dir := range req.extraDirs {
				args = append(args, "--add-dir", dir)
			}
			if req.sessionID != "" {
				args = append(args, "--resume", req.sessionID)
			}
			if req.model != "" {
				args = append(args, "--model", req.model)
			}
			return args
		},
		parse: parseClaudeOutput,
	},
	DriverAgy: {
		driver:         DriverAgy,
		binary:         "agy",
		supportsResume: true,
		supportsRO:     true,
		build: func(req cliExecReq) []string {
			args := []string{"-p", req.prompt, "--output-format", "stream-json"}
			switch req.permission {
			case PermReadOnly:
				args = append(args, "--mode", "plan")
			case PermEdit:
				args = append(args, "--mode", "accept-edits")
			case PermFull:
				args = append(args, "--mode", "auto")
			}
			if req.sessionID != "" {
				args = append(args, "--conversation", req.sessionID)
			}
			if req.model != "" {
				args = append(args, "--model", req.model)
			}
			return args
		},
		parse: parseAgyOutput,
	},
	DriverCodex: {
		driver:     DriverCodex,
		binary:     "codex",
		supportsRO: true,
		build: func(req cliExecReq) []string {
			args := []string{"exec", req.prompt, "--json"}
			if req.permission == PermReadOnly {
				args = append(args, "--sandbox", "read-only")
			} else {
				args = append(args, "--full-auto")
			}
			return args
		},
		parse: parseNDJSON,
	},
	DriverOpenCode: {
		driver:     DriverOpenCode,
		binary:     "opencode",
		supportsRO: true,
		build: func(req cliExecReq) []string {
			args := []string{"run", "--format", "json"}
			if req.permission == PermReadOnly {
				args = append(args, "--agent", "plan")
			} else {
				args = append(args, "--agent", "build")
			}
			if req.model != "" {
				args = append(args, "--model", req.model)
			}
			args = append(args, req.prompt)
			return args
		},
		parse: parseNDJSON,
	},
	DriverCursor: {
		driver:     DriverCursor,
		binary:     "cursor-agent",
		supportsRO: false,
		build: func(req cliExecReq) []string {
			args := []string{"-p", req.prompt}
			if req.permission != PermReadOnly {
				args = append(args, "--approve-mcps", "--force")
			}
			return args
		},
		parse: func(stdout string) (string, string, error) {
			return strings.TrimSpace(stdout), "", nil
		},
	},
}

var cliDriverOrder = []string{DriverClaude, DriverAgy, DriverCodex, DriverOpenCode, DriverCursor}

// SupportsReadOnlyDriver reports whether driver enforces a non-interactive read-only mode.
func SupportsReadOnlyDriver(driver string) bool {
	if driver == DriverDeepAI {
		return true
	}
	spec, ok := cliSpecs[driver]
	return ok && spec.supportsRO
}

// NormalizeDriver normalizes driver aliases ("antigravity" -> "agy", etc.).
func NormalizeDriver(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", DriverDeepAI, "native":
		return DriverDeepAI
	case DriverClaude, "claude-code", "claude_code":
		return DriverClaude
	case DriverAgy, "antigravity":
		return DriverAgy
	case DriverCodex:
		return DriverCodex
	case DriverOpenCode, "open-code":
		return DriverOpenCode
	case DriverCursor, "cursor-agent":
		return DriverCursor
	default:
		return s
	}
}

// ParseDriverModel resolves explicit driver and model, supporting "cli:<driver>[/<model>]" shorthand.
func ParseDriverModel(driver, model string) (string, string) {
	d := strings.TrimSpace(driver)
	m := strings.TrimSpace(model)
	if d == "" && strings.HasPrefix(strings.ToLower(m), "cli:") {
		rest := strings.TrimSpace(m[4:])
		if drv, sub, ok := strings.Cut(rest, "/"); ok {
			return NormalizeDriver(drv), strings.TrimSpace(sub)
		}
		return NormalizeDriver(rest), ""
	}
	return NormalizeDriver(d), m
}

// AvailableCLIDrivers probes PATH (including interactive shell PATH) for
// supported headless coding/review CLIs.
func AvailableCLIDrivers() []string {
	prof := loadUserShellProfile()
	pathEnv := mergePath(os.Getenv("PATH"), prof.path)
	var out []string
	for _, name := range cliDriverOrder {
		spec := cliSpecs[name]
		bin := spec.binary
		if raw, ok := prof.aliases[bin]; ok {
			if ab, _, _ := parseAliasCommand(raw); ab != "" {
				bin = ab
			}
		}
		if _, err := lookPathIn(bin, pathEnv); err == nil {
			out = append(out, name)
		}
	}
	return out
}

type shellProfile struct {
	path    string
	env     []string
	aliases map[string]string
}

var (
	shellProbeOnce    sync.Once
	shellProfileCache shellProfile
	shellEnvKeys      = []string{
		"CLAUDE_CONFIG_DIR",
		"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
		"http_proxy", "https_proxy", "all_proxy", "no_proxy",
	}
	readOnlyBlockedFlags = map[string]bool{
		"--dangerously-skip-permissions":             true,
		"--allow-dangerously-skip-permissions":       true,
		"--dangerously-bypass-approvals-and-sandbox": true,
		"--full-auto":        true,
		"--force":            true,
		"--yolo":             true,
		"--approve-mcps":     true,
		"--permission-mode":  true,
		"--sandbox":          true,
		"-s":                 true,
		"--ask-for-approval": true,
		"-a":                 true,
		"--mode":             true,
		"--agent":            true,
		"--allowedTools":     true,
		"--allowed-tools":    true,
		"--disallowedTools":  true,
		"--disallowed-tools": true,
	}
	flagsWithValue = map[string]bool{
		"-p": true, "--print": true,
		"--output-format": true, "--input-format": true,
		"--permission-mode": true, "--allowedTools": true, "--allowed-tools": true,
		"--disallowedTools": true, "--disallowed-tools": true,
		"--sandbox": true, "-s": true, "--ask-for-approval": true, "-a": true,
		"--model": true, "--resume": true, "--conversation": true,
		"--mode": true, "--agent": true, "--effort": true,
		"--max-turns": true, "--json-schema": true, "--settings": true,
		"--add-dir": true,
	}
)

func loadUserShellProfile() shellProfile {
	shellProbeOnce.Do(func() {
		shellProfileCache = probeUserShell()
	})
	return shellProfileCache
}

func probeUserShell() shellProfile {
	prof := shellProfile{aliases: map[string]string{}}
	if os.Getenv("DEEPAI_SWARM_NO_SHELL_PROBE") == "1" {
		return prof
	}
	shell := strings.TrimSpace(os.Getenv("SHELL"))
	if shell == "" {
		shell = "/bin/zsh"
	}
	if _, err := os.Stat(shell); err != nil {
		return prof
	}
	var script strings.Builder
	script.WriteString("printf '__DEEPAI_ENV__PATH=%s\\n' \"$PATH\"; ")
	for _, k := range shellEnvKeys {
		fmt.Fprintf(&script, "[ -n \"${%s:-}\" ] && printf '__DEEPAI_ENV__%s=%%s\\n' \"$%s\"; ", k, k, k)
	}
	if filepath.Base(shell) == "zsh" {
		for _, name := range cliDriverOrder {
			bin := cliSpecs[name].binary
			fmt.Fprintf(&script, "(( $+aliases[%s] )) && printf '__DEEPAI_ALIAS__%s=%%s\\n' \"${aliases[%s]}\"; ", bin, bin, bin)
		}
	} else {
		for _, name := range cliDriverOrder {
			bin := cliSpecs[name].binary
			fmt.Fprintf(&script, "_a=$(alias %s 2>/dev/null) && printf '__DEEPAI_ALIAS__%s=%%s\\n' \"$_a\"; ", bin, bin)
		}
	}
	script.WriteString("true")

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, shell, "-ic", script.String())
	cmd.Dir = os.TempDir()
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.WaitDelay = time.Second
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	out, err := cmd.Output()
	if err != nil && len(out) == 0 {
		return prof
	}
	return parseShellProbeOutput(string(out))
}

func parseShellProbeOutput(out string) shellProfile {
	prof := shellProfile{aliases: map[string]string{}}
	for line := range strings.Lines(out) {
		line = strings.TrimRight(line, "\r\n")
		if rest, ok := strings.CutPrefix(line, "__DEEPAI_ENV__"); ok {
			k, v, ok := strings.Cut(rest, "=")
			if !ok || v == "" {
				continue
			}
			if k == "PATH" {
				prof.path = v
			} else {
				prof.env = append(prof.env, k+"="+v)
			}
		} else if rest, ok := strings.CutPrefix(line, "__DEEPAI_ALIAS__"); ok {
			name, val, ok := strings.Cut(rest, "=")
			if !ok || strings.TrimSpace(val) == "" {
				continue
			}
			val = strings.TrimSpace(val)
			if after, isBash := strings.CutPrefix(val, "alias "+name+"="); isBash {
				if words := splitShellWords(after); len(words) == 1 {
					val = words[0]
				}
			}
			prof.aliases[name] = val
		}
	}
	return prof
}

func splitShellWords(s string) []string {
	var words []string
	var cur strings.Builder
	inToken := false
	quote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote == '\'' {
			if c == '\'' {
				quote = 0
			} else {
				cur.WriteByte(c)
			}
			continue
		}
		if quote == '"' {
			if c == '"' {
				quote = 0
			} else if c == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
			} else {
				cur.WriteByte(c)
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			inToken = true
		case '\\':
			if i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				inToken = true
			}
		case ' ', '\t', '\n', '\r':
			if inToken {
				words = append(words, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}
	if inToken {
		words = append(words, cur.String())
	}
	return words
}

func parseAliasCommand(raw string) (binary string, env []string, extraArgs []string) {
	tokens := splitShellWords(raw)
	i := 0
	for i < len(tokens) {
		tok := tokens[i]
		if tok == "env" || tok == "command" || tok == "exec" {
			i++
			for tok == "env" && i < len(tokens) {
				if tokens[i] == "-u" && i+1 < len(tokens) {
					i += 2
					continue
				}
				if k, _, ok := strings.Cut(tokens[i], "="); ok && k != "" && !strings.HasPrefix(k, "-") {
					env = append(env, tokens[i])
					i++
					continue
				}
				break
			}
			continue
		}
		if k, _, ok := strings.Cut(tok, "="); ok && k != "" && !strings.HasPrefix(k, "-") {
			env = append(env, tok)
			i++
			continue
		}
		binary = tok
		extraArgs = tokens[i+1:]
		break
	}
	return binary, env, extraArgs
}

func filterAliasArgs(aliasArgs, baseArgs []string, permission string) []string {
	existing := make(map[string]bool, len(baseArgs))
	for _, a := range baseArgs {
		if strings.HasPrefix(a, "-") {
			k, _, _ := strings.Cut(a, "=")
			existing[k] = true
		}
	}
	var out []string
	for i := 0; i < len(aliasArgs); i++ {
		tok := aliasArgs[i]
		if strings.HasPrefix(tok, "-") {
			flag, _, hasEq := strings.Cut(tok, "=")
			if permission == PermReadOnly && readOnlyBlockedFlags[flag] {
				if !hasEq && flagsWithValue[flag] && i+1 < len(aliasArgs) {
					i++
				}
				continue
			}
			if existing[flag] {
				if !hasEq && flagsWithValue[flag] && i+1 < len(aliasArgs) {
					i++
				}
				continue
			}
			out = append(out, tok)
			if !hasEq && flagsWithValue[flag] && i+1 < len(aliasArgs) {
				i++
				out = append(out, aliasArgs[i])
			}
			continue
		}
		out = append(out, tok)
	}
	return out
}

func mergeEnv(base []string, overrides ...[]string) []string {
	order := make([]string, 0, len(base))
	vals := make(map[string]string, len(base))
	apply := func(list []string) {
		for _, kv := range list {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" {
				continue
			}
			if _, seen := vals[k]; !seen {
				order = append(order, k)
			}
			vals[k] = v
		}
	}
	apply(base)
	for _, ov := range overrides {
		apply(ov)
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+"="+vals[k])
	}
	return out
}

func mergePath(cur, extra string) string {
	seen := map[string]bool{}
	var parts []string
	add := func(raw string) {
		for _, p := range filepath.SplitList(raw) {
			if p == "" || !filepath.IsAbs(p) {
				continue
			}
			c := filepath.Clean(p)
			if !seen[c] {
				seen[c] = true
				parts = append(parts, c)
			}
		}
	}
	add(cur)
	add(extra)
	return strings.Join(parts, string(os.PathListSeparator))
}

func envValue(env []string, key string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if k, v, ok := strings.Cut(env[i], "="); ok && k == key {
			return v
		}
	}
	return ""
}

// lookPathIn resolves an executable strictly against absolute PATH directories,
// refusing empty (".") or relative segments so untrusted repositories/worktrees
// cannot hijack CLI driver execution.
func lookPathIn(binary, pathEnv string) (string, error) {
	if strings.ContainsRune(binary, os.PathSeparator) {
		if !filepath.IsAbs(binary) {
			return "", exec.ErrNotFound
		}
		if fi, err := os.Stat(binary); err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0 {
			return binary, nil
		}
		return "", exec.ErrNotFound
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		cand := filepath.Join(dir, binary)
		if fi, err := os.Stat(cand); err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0 {
			return cand, nil
		}
	}
	return "", exec.ErrNotFound
}

func resolveCLICommand(defaultBinary string, baseArgs []string, permission string, extraEnv []string) (binary string, args []string, env []string) {
	prof := loadUserShellProfile()
	binary = defaultBinary
	var aliasEnv, aliasArgs []string
	if raw, ok := prof.aliases[defaultBinary]; ok {
		ab, ae, aa := parseAliasCommand(raw)
		if ab != "" {
			binary = ab
		}
		aliasEnv = ae
		aliasArgs = aa
	}
	mergedPath := mergePath(os.Getenv("PATH"), prof.path)
	env = mergeEnv(
		sanitizedCLIEnv(nil),
		[]string{"PATH=" + mergedPath},
		prof.env,
		aliasEnv,
		extraEnv,
	)
	if found, err := lookPathIn(binary, envValue(env, "PATH")); err == nil {
		binary = found
	}
	if filtered := filterAliasArgs(aliasArgs, baseArgs, permission); len(filtered) > 0 {
		args = append(filtered, baseArgs...)
	} else {
		args = baseArgs
	}
	return binary, args, env
}

var strippedCLIEnvKeys = map[string]bool{
	"ANTHROPIC_API_KEY":        true,
	"ANTHROPIC_BASE_URL":       true,
	"ANTHROPIC_AUTH_TOKEN":     true,
	"ANTHROPIC_RELAY_API_KEY":  true,
	"OPENAI_API_KEY":           true,
	"OPENAI_BASE_URL":          true,
	"GEMINI_API_KEY":           true,
	"DEEPSEEK_API_KEY":         true,
	"GROK_API_KEY":             true,
	"DEEPAI_MAX_OUTPUT_TOKENS": true,
	"DEEPAI_TOKEN_METRICS":     true,
}

// sanitizedCLIEnv strips deepai's own provider keys loaded from ~/.deepai/.env
// so external CLIs (claude, agy, codex, opencode) use their own configured auth
// and base URL instead of stalling or failing against an unrelated relay.
func sanitizedCLIEnv(extra []string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if ok && strippedCLIEnvKeys[k] {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

func classifyErrorKind(msg string) string {
	l := strings.ToLower(msg)
	switch {
	case strings.Contains(l, "oauth") ||
		strings.Contains(l, "authenticate") ||
		strings.Contains(l, "unauthorized") ||
		strings.Contains(l, "login") ||
		strings.Contains(l, "api key") ||
		strings.Contains(l, "api_key") ||
		strings.Contains(l, "credential") ||
		strings.Contains(l, "401") ||
		strings.Contains(l, "403"):
		return "auth"
	case strings.Contains(l, "quota") ||
		strings.Contains(l, "resource_exhausted") ||
		strings.Contains(l, "rate limit") ||
		strings.Contains(l, "rate_limit") ||
		strings.Contains(l, "429"):
		return "quota"
	case strings.Contains(l, "deadline exceeded") ||
		strings.Contains(l, "timed out") ||
		strings.Contains(l, "timeout"):
		return "timeout"
	default:
		return "error"
	}
}

// cliLineWriter streams subprocess output without any per-line size limit,
// caps retained memory, and synchronizes reads so WaitDelay aborts stay race-free.
type cliLineWriter struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	pending  bytes.Buffer
	maxBytes int
	onLine   func(string)
}

func (w *cliLineWriter) Write(p []byte) (int, error) {
	var lines []string
	w.mu.Lock()
	if w.maxBytes <= 0 || w.buf.Len() < w.maxBytes {
		keep := p
		if w.maxBytes > 0 && w.buf.Len()+len(keep) > w.maxBytes {
			keep = keep[:w.maxBytes-w.buf.Len()]
		}
		w.buf.Write(keep)
	}
	if w.onLine != nil {
		for _, b := range p {
			if b == '\n' {
				line := strings.TrimRight(w.pending.String(), "\r")
				w.pending.Reset()
				if strings.TrimSpace(line) != "" {
					lines = append(lines, line)
				}
			} else if w.pending.Len() < 1024*1024 {
				w.pending.WriteByte(b)
			}
		}
	}
	w.mu.Unlock()
	for _, line := range lines {
		w.onLine(line)
	}
	return len(p), nil
}

func (w *cliLineWriter) FlushLine() {
	if w.onLine == nil {
		return
	}
	w.mu.Lock()
	line := strings.TrimRight(w.pending.String(), "\r")
	w.pending.Reset()
	w.mu.Unlock()
	if strings.TrimSpace(line) != "" {
		w.onLine(line)
	}
}

func (w *cliLineWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.TrimRight(w.buf.String(), "\r\n")
}

func runCLISubprocess(ctx context.Context, binary string, args []string, workDir string, env []string, onLine func(string)) (stdout, stderr string, exitCode int, err error) {
	cmd := exec.Command(binary, args...)
	if workDir != "" {
		cmd.Dir = workDir
	}
	cmd.Stdin = nil
	cmd.Env = env
	if len(cmd.Env) == 0 {
		cmd.Env = sanitizedCLIEnv(nil)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = cliWaitDelay

	outWriter := &cliLineWriter{maxBytes: maxCLIOutputBytes, onLine: onLine}
	errWriter := &cliLineWriter{maxBytes: 4 * 1024 * 1024}
	cmd.Stdout = outWriter
	cmd.Stderr = errWriter
	if err := cmd.Start(); err != nil {
		return "", "", -1, err
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	select {
	case err = <-waitCh:
		outWriter.FlushLine()
		if errors.Is(err, exec.ErrWaitDelay) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			if cmd.ProcessState != nil && cmd.ProcessState.ExitCode() == 0 {
				err = nil
			}
		}
		if err != nil {
			if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
				exitCode = exitErr.ExitCode()
			} else {
				exitCode = -1
			}
		}
		return outWriter.String(), errWriter.String(), exitCode, err
	case <-ctx.Done():
		pgid := cmd.Process.Pid
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
		select {
		case <-waitCh:
		case <-time.After(cliKillGrace):
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-waitCh
		}
		outWriter.FlushLine()
		return outWriter.String(), errWriter.String(), -1, ctx.Err()
	}
}

type claudeEnvelope struct {
	Type           string   `json:"type"`
	Result         string   `json:"result"`
	IsError        bool     `json:"is_error"`
	TerminalReason string   `json:"terminal_reason"`
	SessionID      string   `json:"session_id"`
	Error          string   `json:"error"`
	Errors         []string `json:"errors"`
}

func (e claudeEnvelope) errMsg() string {
	if strings.TrimSpace(e.Result) != "" {
		return strings.TrimSpace(e.Result)
	}
	if strings.TrimSpace(e.Error) != "" {
		return strings.TrimSpace(e.Error)
	}
	if len(e.Errors) > 0 {
		return strings.TrimSpace(strings.Join(e.Errors, "; "))
	}
	if strings.TrimSpace(e.TerminalReason) != "" {
		return "claude " + strings.TrimSpace(e.TerminalReason)
	}
	return "claude returned is_error=true"
}

func parseClaudeOutput(stdout string) (string, string, error) {
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		return "", "", nil
	}
	var single claudeEnvelope
	if err := json.Unmarshal([]byte(trimmed), &single); err == nil && (single.Result != "" || single.IsError || single.SessionID != "" || single.Error != "") {
		if single.IsError {
			return "", single.SessionID, errors.New(single.errMsg())
		}
		if single.Result != "" {
			return single.Result, single.SessionID, nil
		}
		if single.Type != "" {
			return "", single.SessionID, nil
		}
		return trimmed, single.SessionID, nil
	}
	var sid, lastResult string
	var lastErr error
	var sawEvent bool
	for rawLine := range strings.Lines(trimmed) {
		line := strings.TrimSpace(rawLine)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var ev claudeEnvelope
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Type != "" || ev.SessionID != "" || ev.Result != "" || ev.IsError {
			sawEvent = true
		}
		if ev.SessionID != "" {
			sid = ev.SessionID
		}
		if ev.Type == "result" || ev.IsError || ev.Result != "" {
			if ev.IsError {
				lastErr = errors.New(ev.errMsg())
			} else if ev.Result != "" {
				lastResult = ev.Result
				lastErr = nil
			}
		}
	}
	if lastErr != nil {
		return "", sid, lastErr
	}
	if lastResult != "" {
		return lastResult, sid, nil
	}
	if sawEvent {
		return "", sid, nil
	}
	return trimmed, sid, nil
}

type agyResultObj struct {
	ConversationID string `json:"conversation_id"`
	SessionID      string `json:"session_id"`
	Status         string `json:"status"`
	Response       string `json:"response"`
	Result         string `json:"result"`
	Error          string `json:"error"`
}

func (r agyResultObj) id() string {
	if r.ConversationID != "" {
		return r.ConversationID
	}
	return r.SessionID
}

func (r agyResultObj) text() string {
	if r.Response != "" {
		return r.Response
	}
	return r.Result
}

func (r agyResultObj) errIfFailed() error {
	st := strings.ToUpper(strings.TrimSpace(r.Status))
	if st == "ERROR" || st == "FAILED" || strings.TrimSpace(r.Error) != "" {
		msg := strings.TrimSpace(r.Error)
		if msg == "" {
			msg = strings.TrimSpace(r.text())
		}
		if msg == "" {
			msg = "agy status " + st
		}
		return errors.New(msg)
	}
	return nil
}

func parseAgyOutput(stdout string) (string, string, error) {
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		return "", "", nil
	}
	var single agyResultObj
	if err := json.Unmarshal([]byte(trimmed), &single); err == nil && (single.Response != "" || single.Result != "" || single.Status != "" || single.ConversationID != "" || single.SessionID != "" || single.Error != "") {
		if err := single.errIfFailed(); err != nil {
			return "", single.id(), err
		}
		if txt := strings.TrimSpace(single.text()); txt != "" {
			return txt, single.id(), nil
		}
		return "", single.id(), nil
	}
	var sid, finalRes string
	var deltaBuf strings.Builder
	var lastErr error
	var sawEvent bool
	for rawLine := range strings.Lines(trimmed) {
		line := strings.TrimSpace(rawLine)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var ev struct {
			Event          string       `json:"event"`
			ConversationID string       `json:"conversation_id"`
			Result         agyResultObj `json:"result"`
			StepUpdate     struct {
				StepType  string `json:"step_type"`
				TextDelta string `json:"text_delta"`
			} `json:"step_update"`
		}
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Event != "" || ev.ConversationID != "" {
			sawEvent = true
		}
		if ev.ConversationID != "" {
			sid = ev.ConversationID
		}
		switch ev.Event {
		case "step_update":
			if ev.StepUpdate.StepType == "agent_response" && ev.StepUpdate.TextDelta != "" {
				deltaBuf.WriteString(ev.StepUpdate.TextDelta)
			}
		case "result":
			if ev.Result.id() != "" {
				sid = ev.Result.id()
			}
			if err := ev.Result.errIfFailed(); err != nil {
				lastErr = err
			} else if txt := strings.TrimSpace(ev.Result.text()); txt != "" {
				finalRes = txt
				lastErr = nil
			}
		}
	}
	if lastErr != nil {
		return "", sid, lastErr
	}
	if finalRes != "" {
		return finalRes, sid, nil
	}
	if txt := strings.TrimSpace(deltaBuf.String()); txt != "" {
		return txt, sid, nil
	}
	if sawEvent {
		return "", sid, nil
	}
	return trimmed, sid, nil
}

func parseNDJSON(stdout string) (string, string, error) {
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		return "", "", nil
	}
	var lastText, sessionID string
	var sawEvent bool
	for rawLine := range strings.Lines(trimmed) {
		line := strings.TrimSpace(rawLine)
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			continue
		}
		sawEvent = true
		for _, k := range []string{"session_id", "sessionID", "thread_id", "conversation_id"} {
			if sid, ok := obj[k].(string); ok && sid != "" {
				sessionID = sid
				break
			}
		}
		for _, k := range []string{"result", "text", "content", "message"} {
			if s, ok := obj[k].(string); ok && strings.TrimSpace(s) != "" {
				lastText = s
			}
		}
		if item, ok := obj["item"].(map[string]any); ok {
			if s, ok := item["text"].(string); ok && strings.TrimSpace(s) != "" {
				lastText = s
			}
		}
	}
	if lastText == "" && !sawEvent {
		lastText = trimmed
	}
	return lastText, sessionID, nil
}

func capBoardText(s string) string {
	if len(s) <= maxBoardMessageBytes {
		return s
	}
	return models.TruncateBytes(s, maxBoardMessageBytes) +
		fmt.Sprintf("\n… [truncated on board from %d bytes; full output preserved in member transcript]", len(s))
}

func capPromptPostText(s string) string {
	if len(s) <= maxPromptMessageBytes {
		return s
	}
	return models.TruncateBytes(s, maxPromptMessageBytes) +
		fmt.Sprintf(" … [truncated %d bytes; use read_board for full post]", len(s)-maxPromptMessageBytes)
}

func shortOneLine(s string, maxRunes int) string {
	flat := strings.Join(strings.Fields(s), " ")
	if runes := []rune(flat); len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "…"
	}
	return flat
}

func formatBoardSliceForPrompt(msgs []BoardMessage, allMsgs []BoardMessage, peers map[string]*MemberState, member *MemberState) string {
	var b strings.Builder
	citedSeen := map[int64]bool{}
	var toExpand []int64
	for _, m := range msgs {
		citedSeen[m.Seq] = true
		for _, c := range ExtractSeqCitations(m.Text) {
			if !citedSeen[c] {
				citedSeen[c] = true
				toExpand = append(toExpand, c)
			}
		}
	}
	if len(toExpand) > 0 {
		bySeq := make(map[int64]BoardMessage, len(allMsgs))
		for _, am := range allMsgs {
			bySeq[am.Seq] = am
		}
		var expanded []BoardMessage
		for _, c := range toExpand {
			if am, ok := bySeq[c]; ok && MemberSees(member.Role, member.Channels, am.Channel) {
				expanded = append(expanded, am)
			}
		}
		if len(expanded) > 0 {
			b.WriteString("Referenced earlier posts:\n")
			for _, em := range expanded {
				fmt.Fprintf(&b, "- #%d [%s] %s: %s\n", em.Seq, ChannelOf(em.Channel), em.Agent, capPromptPostText(em.Text))
			}
			b.WriteString("\n")
		}
	}
	b.WriteString("Unread board messages:\n")
	for _, m := range msgs {
		fmt.Fprintf(&b, "- #%d [%s] %s: %s\n", m.Seq, ChannelOf(m.Channel), m.Agent, capPromptPostText(m.Text))
	}

	// Render full active swarm roster (including reviewers, critics, architects, and
	// coordinator, plus worktree paths/branches) so agents know whom to @mention for
	// multi-round discussion, review handoff, and verification.
	peerNames := make([]string, 0, len(peers))
	for name, pm := range peers {
		if pm == nil || pm.Name == member.Name || pm.Killed {
			continue
		}
		peerNames = append(peerNames, name)
	}
	slices.SortFunc(peerNames, func(a, b string) int {
		if a == "coordinator" {
			return -1
		}
		if b == "coordinator" {
			return 1
		}
		return strings.Compare(a, b)
	})
	if len(peerNames) > 0 {
		b.WriteString("\nActive swarm roster (mention via @name to collaborate/review):\n")
		for _, name := range peerNames {
			pm := peers[name]
			perm := pm.Permission
			if perm == "" && pm.Role == "coordinator" {
				perm = "coordinator"
			}
			var meta []string
			meta = append(meta, "role="+pm.Role)
			if perm != "" {
				meta = append(meta, "perm="+perm)
			}
			if pm.Branch != "" {
				meta = append(meta, "branch="+pm.Branch)
			}
			if pm.WorkDir != "" && (pm.Branch != "" || pm.WorkDir != member.WorkDir) {
				meta = append(meta, "work_dir="+pm.WorkDir)
			}
			line := fmt.Sprintf("  - @%s [%s]", pm.Name, strings.Join(meta, ", "))
			if brief := shortOneLine(pm.Brief, 110); brief != "" {
				line += ": " + brief
			}
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}

	out := b.String()
	if len(out) > maxInboxPromptBytes {
		out = models.TruncateBytes(out, maxInboxPromptBytes) + "\n… [inbox truncated; call read_board for earlier messages]\n"
	}
	return out
}

func summarizeCLIActivity(line string) string {
	var obj map[string]any
	if err := json.Unmarshal([]byte(line), &obj); err != nil {
		return ""
	}
	if ev, ok := obj["event"].(string); ok && ev != "" {
		switch ev {
		case "init":
			return "session initialized"
		case "step_update":
			su, _ := obj["step_update"].(map[string]any)
			if su == nil {
				return ""
			}
			st, _ := su["step_type"].(string)
			if st == "" || st == "user_input" {
				return ""
			}
			switch st {
			case "agent_response":
				return "writing response..."
			case "thinking":
				return "thinking..."
			}
			state, _ := su["state"].(string)
			toolName, _ := su["tool_name"].(string)
			if toolName == "" {
				toolName, _ = su["tool"].(string)
			}
			idx, _ := su["step_index"].(float64)
			label := st
			if toolName != "" {
				label = toolName
			}
			if state != "" {
				return fmt.Sprintf("step #%d: %s (%s)", int(idx), label, strings.ToLower(state))
			}
			return fmt.Sprintf("step #%d: %s", int(idx), label)
		}
		return ""
	}
	if t, ok := obj["type"].(string); ok && t != "" {
		if t == "system" {
			if sub, _ := obj["subtype"].(string); sub == "init" {
				return "session initialized"
			}
			return ""
		}
		if t == "assistant" {
			if msg, ok := obj["message"].(map[string]any); ok {
				if content, ok := msg["content"].([]any); ok {
					for i := len(content) - 1; i >= 0; i-- {
						item, _ := content[i].(map[string]any)
						it, _ := item["type"].(string)
						switch it {
						case "tool_use":
							name, _ := item["name"].(string)
							detail := ""
							if inp, ok := item["input"].(map[string]any); ok {
								for _, k := range []string{"file_path", "path", "command", "pattern"} {
									if s, ok := inp[k].(string); ok && strings.TrimSpace(s) != "" {
										detail = shortOneLine(s, 48)
										break
									}
								}
							}
							if detail != "" {
								return "Running " + name + " (" + detail + ")"
							}
							return "Running " + name
						case "thinking":
							return "thinking..."
						case "text":
							return "writing response..."
						}
					}
				}
			}
			return ""
		}
		if tool, ok := obj["tool"].(string); ok && tool != "" {
			return t + ": " + tool
		}
		if name, ok := obj["name"].(string); ok && name != "" {
			return t + ": " + name
		}
		return t
	}
	return ""
}
