package mcpserver

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSeatNameNotes(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", dir)
	if note := (&claudeHost{}).NameForSeat(context.Background(), "vox-canvas", ""); note != "" {
		t.Errorf("without the hook, claude promised %q", note)
	}
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte(`{"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"'/bin/birdie' hook claude user-prompt-submit --as 'claude'"}]}]}}`), 0o600)
	if note := (&claudeHost{}).NameForSeat(context.Background(), "vox-canvas", ""); !strings.Contains(note, "vox-canvas") {
		t.Errorf("with the hook, note = %q", note)
	}
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte(`{"disableAllHooks":true,"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"'/bin/birdie' hook claude user-prompt-submit --as 'claude'"}]}]}}`), 0o600)
	if note := (&claudeHost{}).NameForSeat(context.Background(), "vox-canvas", ""); note != "" {
		t.Errorf("with hooks disabled, claude promised %q", note)
	}
	note := (&antigravityHost{}).NameForSeat(context.Background(), "ceo", "af98ec06-2b22-49c9-a1a2-27d711a3acb2")
	for _, want := range []string{"UpdateConversation", `"title":"ceo"`, `"conversationId":"af98ec06-2b22-49c9-a1a2-27d711a3acb2"`, "$ANTIGRAVITY_CSRF_TOKEN"} {
		if !strings.Contains(note, want) {
			t.Errorf("antigravity note lacks %s: %s", want, note)
		}
	}
	// Before the bridge knows the conversation, the shell's own id stands in.
	if note := (&antigravityHost{}).NameForSeat(context.Background(), "ceo", "proc-42"); strings.Contains(note, "proc-42") || !strings.Contains(note, "$ANTIGRAVITY_CONVERSATION_ID") {
		t.Errorf("process id put in the command: %s", note)
	}
	// An id that isn't plain stays out of the shell command.
	if note := (&antigravityHost{}).NameForSeat(context.Background(), "ceo", "x'; rm -rf ~"); strings.Contains(note, "rm -rf") || !strings.Contains(note, "$ANTIGRAVITY_CONVERSATION_ID") {
		t.Errorf("odd id put in the command: %s", note)
	}
}

func TestIsClaudeNameHook(t *testing.T) {
	for cmd, want := range map[string]bool{
		"'/bin/birdie' hook claude user-prompt-submit --as 'claude'":                   true,
		"'/Users/a b/birdie' hook claude session-start --as 'claude'":                  true,
		"/bin/birdie hook claude session-start --as claude":                            true,
		"audit; '/bin/birdie' hook claude user-prompt-submit --as 'claude'; audit-end": false,
		"echo ' hook claude '": false,
		`'/Users/Ada O'\''Neil/birdie' hook claude session-start --as 'claude'`: true,
	} {
		if got := IsClaudeNameHook(cmd); got != want {
			t.Errorf("%q: %v", cmd, got)
		}
	}
}

func TestClaudeSessionName(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", dir)
	os.MkdirAll(filepath.Join(dir, "sessions"), 0o700)
	os.WriteFile(filepath.Join(dir, "sessions", "1.json"), []byte(`{"sessionId":"a","name":"vox-prime"}`), 0o600)
	os.WriteFile(filepath.Join(dir, "sessions", "2.json"), []byte(`not json`), 0o600)
	if got := ClaudeSessionName("a"); got != "vox-prime" {
		t.Errorf("name = %q", got)
	}
	if got := ClaudeSessionName("b"); got != "" {
		t.Errorf("unknown session named %q", got)
	}
}
