package swarm

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MainChannel = "main"
	AllChannels = "*"
)

var (
	memberNameRE  = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,23}$")
	channelNameRE = regexp.MustCompile("^[a-z][a-z0-9-]{0,23}$")
	copySuffixRE  = regexp.MustCompile(`^(.+)-\d+$`)
	reservedNames = map[string]bool{"all": true, "main": true, "here": true, "user": true, "system": true}
	reservedChans = map[string]bool{"main": true, "all": true, "here": true}
)

// ValidMemberName reports whether name is legal for a non-coordinator member.
func ValidMemberName(name string) bool {
	if !memberNameRE.MatchString(name) || reservedNames[name] {
		return false
	}
	return name != "coordinator" && !strings.HasPrefix(name, "coordinator-")
}

// ValidChannelName reports whether ch is a legal non-main channel name.
func ValidChannelName(ch string) bool {
	return channelNameRE.MatchString(ch) && !reservedChans[ch]
}

// ChannelOf normalizes an empty channel name to MainChannel.
func ChannelOf(ch string) string {
	ch = strings.TrimSpace(strings.ToLower(ch))
	if ch == "" {
		return MainChannel
	}
	return ch
}

func isNameRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-'
}

func hasAtToken(lowerText, lowerToken string) bool {
	if lowerToken == "" {
		return false
	}
	offset := 0
	for {
		idx := strings.IndexByte(lowerText[offset:], '@')
		if idx < 0 {
			return false
		}
		pos := offset + idx
		offset = pos + 1
		if pos > 0 {
			before, _ := utf8.DecodeLastRuneInString(lowerText[:pos])
			if isNameRune(before) {
				continue
			}
		}
		after := pos + 1
		if !strings.HasPrefix(lowerText[after:], lowerToken) {
			continue
		}
		end := after + len(lowerToken)
		if end >= len(lowerText) {
			return true
		}
		next, _ := utf8.DecodeRuneInString(lowerText[end:])
		if !isNameRune(next) {
			return true
		}
	}
}

func matchesMemberToken(lowerText, lowerName string) bool {
	if hasAtToken(lowerText, lowerName) {
		return true
	}
	if m := copySuffixRE.FindStringSubmatch(lowerName); len(m) == 2 {
		return hasAtToken(lowerText, m[1])
	}
	return false
}

func stripQuotedLines(text string) string {
	if !strings.Contains(text, ">") {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	for line := range strings.Lines(text) {
		if strings.HasPrefix(strings.TrimLeft(line, " \t"), ">") {
			continue
		}
		b.WriteString(line)
	}
	return b.String()
}

// MentionsOf extracts direct member mentions (including numbered copy prefixes
// like @worker -> worker-1), @all broadcast, and @#channel mentions.
// Markdown blockquote lines (starting with '>') are ignored so quoting earlier
// messages does not accidentally re-wake peers.
func MentionsOf(text string, memberNames []string) (direct []string, all bool, channels []string) {
	lower := strings.ToLower(stripQuotedLines(text))
	for _, name := range memberNames {
		if matchesMemberToken(lower, strings.ToLower(name)) {
			direct = append(direct, name)
		}
	}
	slices.Sort(direct)
	all = hasAtToken(lower, "all")
	channels = extractChannelMentions(lower)
	return direct, all, channels
}

func extractChannelMentions(lower string) []string {
	var out []string
	offset := 0
	for {
		idx := strings.Index(lower[offset:], "@#")
		if idx < 0 {
			break
		}
		pos := offset + idx
		offset = pos + 2
		if pos > 0 {
			before, _ := utf8.DecodeLastRuneInString(lower[:pos])
			if isNameRune(before) {
				continue
			}
		}
		end := pos + 2
		for end < len(lower) {
			r, size := utf8.DecodeRuneInString(lower[end:])
			if !isNameRune(r) {
				break
			}
			end += size
		}
		name := lower[pos+2 : end]
		if ValidChannelName(name) && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

// EffectiveChannels resolves a member's channel subscriptions from its role.
func EffectiveChannels(role string, stored []string) []string {
	if len(stored) > 0 {
		return slices.Clone(stored)
	}
	switch role {
	case "coordinator", "narrator", "monitor":
		return []string{AllChannels}
	default:
		return nil
	}
}

// MemberSees reports whether a member with role and subscriptions can see msgCh.
func MemberSees(role string, stored []string, msgCh string) bool {
	msgCh = ChannelOf(msgCh)
	if msgCh == MainChannel {
		return true
	}
	subs := EffectiveChannels(role, stored)
	return slices.Contains(subs, AllChannels) || slices.Contains(subs, msgCh)
}

// MemberMatchesWake reports whether a board message should wake a parked member.
func MemberMatchesWake(m *MemberState, msg BoardMessage, mentionsOnly bool) bool {
	if m == nil || m.Killed || msg.Agent == m.Name {
		return false
	}
	if slices.Contains(msg.Mentions, m.Name) || msg.All {
		return true
	}
	if len(msg.Channels) > 0 {
		subs := EffectiveChannels(m.Role, m.Channels)
		if slices.Contains(subs, AllChannels) {
			return true
		}
		for _, ch := range msg.Channels {
			if slices.Contains(subs, ch) {
				return true
			}
		}
	}
	if mentionsOnly {
		return false
	}
	return MemberSees(m.Role, m.Channels, msg.Channel)
}

var seqCitationRE = regexp.MustCompile(`#([1-9][0-9]*)\b`)

// ExtractSeqCitations returns referenced positive #seq numbers in order, deduped.
func ExtractSeqCitations(text string) []int64 {
	matches := seqCitationRE.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []int64
	for _, m := range matches {
		n, err := strconv.ParseInt(m[1], 10, 64)
		if err == nil && n > 0 && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}
