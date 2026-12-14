package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// seatNamer is a Host whose session can take the name of the seat it holds,
// so people find a session in their agent's list by its role.
type seatNamer interface {
	// NameForSeat names session after the seat it has just claimed, or says
	// how it will come to be named, and returns what to tell the model about
	// it. Empty says nothing.
	NameForSeat(ctx context.Context, seat, session string) string
}

// Claude Code takes a new name only from a hook's sessionTitle, so the
// birdie hooks that setup adds rename the session at its next prompt.
func (h *claudeHost) NameForSeat(_ context.Context, seat, _ string) string {
	if !ClaudeHooked() {
		return ""
	}
	return fmt.Sprintf("This session takes the name %s at its next prompt.", seat)
}

// Antigravity renames a conversation through its language server, which only
// the agent's own shell commands can reach, so the model does it. The
// conversation named is the one holding the seat: a subagent's shell has its
// own conversation id, but its calls act for the root conversation.
func (h *antigravityHost) NameForSeat(_ context.Context, seat, session string) string {
	id := `"'"$ANTIGRAVITY_CONVERSATION_ID"'"`
	if plainID.MatchString(session) && !strings.HasPrefix(session, "proc-") {
		id = fmt.Sprintf("%q", session)
	}
	body := fmt.Sprintf(`{"conversationId":%s,"annotations":{"title":%q}}`, id, seat)
	return fmt.Sprintf("Now name this conversation after its seat, so it shows as %s, by running this shell command (Antigravity's conversations API):\n"+
		`curl -sS -X POST "http://$ANTIGRAVITY_LS_ADDRESS/product.v1.ConversationService/UpdateConversation" -H "Content-Type: application/json" -H "Connect-Protocol-Version: 1" -H "x-antigravity-csrf-token: $ANTIGRAVITY_CSRF_TOKEN" -d '%s'`,
		seat, body)
}

// ClaudeHooked says whether Claude Code's user settings run birdie's
// UserPromptSubmit hook, which names a session after its seat.
func ClaudeHooked() bool {
	b, err := os.ReadFile(filepath.Join(claudeDir(), "settings.json"))
	if err != nil {
		return false
	}
	var s struct {
		DisableAllHooks bool `json:"disableAllHooks"`
		Hooks           map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if json.Unmarshal(b, &s) != nil || s.DisableAllHooks {
		return false
	}
	for _, group := range s.Hooks["UserPromptSubmit"] {
		for _, h := range group.Hooks {
			if IsClaudeNameHook(h.Command) {
				return true
			}
		}
	}
	return false
}

// plainID is an id safe to put in a shell command's single-quoted JSON.
var plainID = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// claudeNameHook is the whole command birdie setup writes for a Claude Code
// hook, and nothing else: a command that only mentions it isn't birdie's.
var claudeNameHook = regexp.MustCompile(`^(?:` + shellWord + `) hook claude (?:session-start|user-prompt-submit) --as (?:` + shellWord + `)$`)

// shellWord is one shell word as setup quotes it: single quotes, with a quote
// inside written '\'', or double quotes, or bare.
const shellWord = `'(?:[^']|'\\'')*'|"[^"]*"|\S+`

// IsClaudeNameHook says whether a Claude Code hook command is one birdie setup wrote.
func IsClaudeNameHook(cmd string) bool { return claudeNameHook.MatchString(cmd) }

// ClaudeSessionName is the name Claude Code gives the running session id, from
// its registry, or "" when no running process has it.
func ClaudeSessionName(id string) string {
	files, _ := filepath.Glob(filepath.Join(claudeDir(), "sessions", "*.json"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		var e claudeEntry
		if err != nil || json.Unmarshal(b, &e) != nil {
			continue
		}
		if e.SessionID == id {
			return e.Name
		}
	}
	return ""
}
