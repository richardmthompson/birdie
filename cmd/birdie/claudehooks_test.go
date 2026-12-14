package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestClaudeHooksKeepOthers(t *testing.T) {
	var settings map[string]any
	json.Unmarshal([]byte(`{"model":"x","hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"other.sh"}]}],"Stop":[{"hooks":[{"type":"command","command":"stop.sh"}]}]}}`), &settings)

	changed, err := claudeHooks(settings, "/bin/birdie", "claude", false)
	if err != nil || !changed {
		t.Fatalf("add: changed=%v err=%v", changed, err)
	}
	b, _ := json.Marshal(settings)
	for _, want := range []string{"other.sh", "stop.sh", `"model":"x"`, "'/bin/birdie' hook claude user-prompt-submit --as 'claude'", "'/bin/birdie' hook claude session-start --as 'claude'"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("after add, missing %s in %s", want, b)
		}
	}
	if changed, _ := claudeHooks(settings, "/bin/birdie", "claude", false); changed {
		t.Error("adding twice changed the settings")
	}
	// A new binary path replaces birdie's entry rather than adding a second.
	claudeHooks(settings, "/new/birdie", "claude", false)
	b, _ = json.Marshal(settings)
	if strings.Contains(string(b), "/bin/birdie") || strings.Count(string(b), " hook claude user-prompt-submit") != 1 {
		t.Errorf("moving the binary left %s", b)
	}

	if changed, err := claudeHooks(settings, "/new/birdie", "claude", true); err != nil || !changed {
		t.Fatalf("remove: changed=%v err=%v", changed, err)
	}
	b, _ = json.Marshal(settings)
	if strings.Contains(string(b), "hook claude") || strings.Contains(string(b), "SessionStart") || !strings.Contains(string(b), "other.sh") || !strings.Contains(string(b), "stop.sh") {
		t.Errorf("after remove: %s", b)
	}
}

func TestClaudeHooksKeepSharedGroup(t *testing.T) {
	var settings map[string]any
	json.Unmarshal([]byte(`{"hooks":{"UserPromptSubmit":[{"matcher":"m","hooks":[{"type":"command","command":"other.sh"},{"type":"command","command":"'/old/birdie' hook claude user-prompt-submit --as 'claude'"}]}]}}`), &settings)
	claudeHooks(settings, "/bin/birdie", "claude", true)
	b, _ := json.Marshal(settings)
	if want := `{"hooks":{"UserPromptSubmit":[{"hooks":[{"command":"other.sh","type":"command"}],"matcher":"m"}]}}`; string(b) != want {
		t.Errorf("removing from a shared group left %s, want %s", b, want)
	}
}

func TestClaudeHooksRefuseOddSettings(t *testing.T) {
	for _, in := range []string{`{"hooks":[]}`, `{"hooks":{"UserPromptSubmit":"x"}}`} {
		var settings map[string]any
		json.Unmarshal([]byte(in), &settings)
		if _, err := claudeHooks(settings, "/bin/birdie", "claude", false); err == nil {
			t.Errorf("%s accepted", in)
		}
	}
}
