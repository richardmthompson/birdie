package mcpserver

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// seatNamer is a Host whose session can take the name of the seat it holds,
// so people find a session in their agent's list by its role.
type seatNamer interface {
	// SeatNameNote is shown to the model once it has claimed seat: what
	// happens to the session's name, or what to do about it. Empty says
	// nothing.
	SeatNameNote(seat string) string
}

// Claude Code takes a new name only from a hook's sessionTitle, so the
// birdie hooks that setup adds rename the session at its next prompt.
func (h *claudeHost) SeatNameNote(seat string) string {
	if !ClaudeHooked() {
		return ""
	}
	return fmt.Sprintf("This session takes the name %s at its next prompt.", seat)
}

// Antigravity renames a conversation through its language server, which only
// the agent's own shell commands can reach, so the model does it.
func (h *antigravityHost) SeatNameNote(seat string) string {
	body := fmt.Sprintf(`{"conversationId":"'"$ANTIGRAVITY_CONVERSATION_ID"'","annotations":{"title":%q}}`, seat)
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
			if strings.Contains(h.Command, " hook claude ") {
				return true
			}
		}
	}
	return false
}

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
