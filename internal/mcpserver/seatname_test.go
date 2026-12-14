package mcpserver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSeatNameNotes(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", dir)
	if note := (&claudeHost{}).SeatNameNote("vox-canvas"); note != "" {
		t.Errorf("without the hook, claude promised %q", note)
	}
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte(`{"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"'/bin/birdie' hook claude user-prompt-submit --as 'claude'"}]}]}}`), 0o600)
	if note := (&claudeHost{}).SeatNameNote("vox-canvas"); !strings.Contains(note, "vox-canvas") {
		t.Errorf("with the hook, note = %q", note)
	}
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte(`{"disableAllHooks":true,"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"'/bin/birdie' hook claude user-prompt-submit --as 'claude'"}]}]}}`), 0o600)
	if note := (&claudeHost{}).SeatNameNote("vox-canvas"); note != "" {
		t.Errorf("with hooks disabled, claude promised %q", note)
	}
	note := (&antigravityHost{}).SeatNameNote("ceo")
	for _, want := range []string{"UpdateConversation", `"title":"ceo"`, "$ANTIGRAVITY_CONVERSATION_ID", "$ANTIGRAVITY_CSRF_TOKEN"} {
		if !strings.Contains(note, want) {
			t.Errorf("antigravity note lacks %s: %s", want, note)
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
