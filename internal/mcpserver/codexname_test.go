package mcpserver

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeCodexServer answers JSON-RPC over a WebSocket on a unix socket, as
// Codex's app-server control socket does, and records the renames it gets.
func fakeCodexServer(t *testing.T, sock string, renames chan<- map[string]string) {
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		if _, err := http.ReadRequest(r); err != nil {
			return
		}
		io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		for {
			var hdr [2]byte
			if _, err := io.ReadFull(r, hdr[:]); err != nil {
				return
			}
			n := int(hdr[1] & 0x7f)
			if n == 126 {
				var ext [2]byte
				io.ReadFull(r, ext[:])
				n = int(binary.BigEndian.Uint16(ext[:]))
			}
			var mask [4]byte
			io.ReadFull(r, mask[:])
			data := make([]byte, n)
			io.ReadFull(r, data)
			for i := range data {
				data[i] ^= mask[i%4]
			}
			var req struct {
				ID     *int              `json:"id"`
				Method string            `json:"method"`
				Params map[string]string `json:"params"`
			}
			json.Unmarshal(data, &req)
			if req.ID == nil {
				continue // a notification
			}
			if req.Method == "thread/name/set" {
				renames <- req.Params
			}
			out, _ := json.Marshal(map[string]any{"id": *req.ID, "result": map[string]any{}})
			conn.Write(append([]byte{0x81, byte(len(out))}, out...))
		}
	}()
}

func TestCodexNameForSeat(t *testing.T) {
	home, err := os.MkdirTemp("/tmp", "cx") // unix socket paths must be short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("CODEX_HOME", home)

	h := &codexHost{}
	if note := h.NameForSeat(context.Background(), "vox-canvas", "proc-42"); note != "" {
		t.Errorf("a session with no thread got %q", note)
	}
	if note := h.NameForSeat(context.Background(), "vox-canvas", "thr-1"); !strings.Contains(note, "couldn't") {
		t.Errorf("with no app server, note = %q", note)
	}

	os.MkdirAll(filepath.Join(home, "app-server-control"), 0o700)
	renames := make(chan map[string]string, 1)
	fakeCodexServer(t, filepath.Join(home, "app-server-control", "app-server-control.sock"), renames)
	note := h.NameForSeat(context.Background(), "vox-canvas", "thr-1")
	if !strings.Contains(note, "now named vox-canvas") {
		t.Errorf("note = %q", note)
	}
	select {
	case got := <-renames:
		if got["threadId"] != "thr-1" || got["name"] != "vox-canvas" {
			t.Errorf("rename sent %v", got)
		}
	default:
		t.Error("no rename reached the app server")
	}
}
