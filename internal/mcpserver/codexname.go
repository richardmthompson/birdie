package mcpserver

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Codex's interactive sessions run on its local app server, which renames a
// thread for any client of its control socket, so the bridge does it itself.
func (h *codexHost) NameForSeat(ctx context.Context, seat, session string) string {
	if session == "" || strings.HasPrefix(session, "proc-") {
		return "" // no thread known yet, only the bridge's process
	}
	if err := codexSetThreadName(ctx, session, seat); err != nil {
		return fmt.Sprintf("This Codex session couldn't take the name %s: %v.", seat, err)
	}
	return fmt.Sprintf("This Codex session is now named %s.", seat)
}

// codexControlSocket is where Codex's app server takes local clients.
func codexControlSocket() string {
	home := os.Getenv("CODEX_HOME")
	if home == "" {
		h, _ := os.UserHomeDir()
		home = filepath.Join(h, ".codex")
	}
	return filepath.Join(home, "app-server-control", "app-server-control.sock")
}

// codexSetThreadName asks Codex's app server to rename a thread: JSON-RPC
// over a WebSocket on its control socket, as `codex app-server` documents.
func codexSetThreadName(ctx context.Context, thread, name string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", codexControlSocket())
	if err != nil {
		return errors.New("its app server isn't running")
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	}
	ws, err := wsOpen(conn)
	if err != nil {
		return err
	}
	if _, err := ws.call(1, "initialize", map[string]any{"clientInfo": map[string]string{"name": "birdie", "version": "1"}}); err != nil {
		return err
	}
	if err := ws.send(map[string]any{"jsonrpc": "2.0", "method": "initialized"}); err != nil {
		return err
	}
	_, err = ws.call(2, "thread/name/set", map[string]string{"threadId": thread, "name": name})
	return err
}

// wsConn is just enough of a WebSocket client for a short JSON-RPC exchange
// with a local server: masked text frames out, whole text frames in.
type wsConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func wsOpen(conn net.Conn) (*wsConn, error) {
	key := make([]byte, 16)
	rand.Read(key)
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", base64.StdEncoding.EncodeToString(key))
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		return nil, fmt.Errorf("its app server didn't answer: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil, fmt.Errorf("its app server refused the connection: %s", resp.Status)
	}
	return &wsConn{conn: conn, r: r}, nil
}

func (w *wsConn) send(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	hdr := []byte{0x81} // final frame, text
	switch n := len(data); {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n < 1<<16:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, 0x80|127)
		hdr = binary.BigEndian.AppendUint64(hdr, uint64(n))
	}
	mask := make([]byte, 4)
	rand.Read(mask)
	for i := range data {
		data[i] ^= mask[i%4]
	}
	_, err = w.conn.Write(append(append(hdr, mask...), data...))
	return err
}

// read returns the next whole text message, skipping control frames.
func (w *wsConn) read() ([]byte, error) {
	var msg []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(w.r, hdr[:]); err != nil {
			return nil, err
		}
		n := uint64(hdr[1] & 0x7f)
		switch n {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(w.r, ext[:]); err != nil {
				return nil, err
			}
			n = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(w.r, ext[:]); err != nil {
				return nil, err
			}
			n = binary.BigEndian.Uint64(ext[:])
		}
		if n > 16<<20 {
			return nil, errors.New("its app server sent too large a message")
		}
		var mask []byte
		if hdr[1]&0x80 != 0 {
			mask = make([]byte, 4)
			if _, err := io.ReadFull(w.r, mask); err != nil {
				return nil, err
			}
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(w.r, data); err != nil {
			return nil, err
		}
		if mask != nil {
			for i := range data {
				data[i] ^= mask[i%4]
			}
		}
		switch op := hdr[0] & 0x0f; op {
		case 0x8:
			return nil, errors.New("its app server closed the connection")
		case 0x1, 0x0:
			msg = append(msg, data...)
			if hdr[0]&0x80 != 0 {
				return msg, nil
			}
		}
		// Pings, pongs and binary frames carry nothing this needs.
	}
}

// call sends a request and waits for its answer, passing over notifications.
func (w *wsConn) call(id int, method string, params any) (json.RawMessage, error) {
	if err := w.send(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
		return nil, err
	}
	for {
		b, err := w.read()
		if err != nil {
			return nil, err
		}
		var resp struct {
			ID     *int            `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(b, &resp) != nil || resp.ID == nil || *resp.ID != id {
			continue
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("%s: %s", method, strings.TrimSpace(resp.Error.Message))
		}
		return resp.Result, nil
	}
}
