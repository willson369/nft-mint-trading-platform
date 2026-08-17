package ws_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/willson369/nft-mint-trading-platform/internal/ws"
)

func TestWebSocketDisconnectAndReconnect(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWS))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "?roomId=room-reconnect"

	conn1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial1: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomSize("room-reconnect") >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hub.RoomSize("room-reconnect") < 1 {
		t.Fatal("client not registered")
	}

	// First message while connected.
	if err := hub.Broadcast("room-reconnect", map[string]any{"type": "danmaku", "data": "hello-1"}); err != nil {
		t.Fatal(err)
	}
	_ = conn1.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg1, err := conn1.ReadMessage()
	if err != nil {
		t.Fatalf("read1: %v", err)
	}
	if !strings.Contains(string(msg1), "hello-1") {
		t.Fatalf("unexpected msg1: %s", msg1)
	}

	// Abrupt disconnect (network blip).
	_ = conn1.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomSize("room-reconnect") == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Client reconnects with exponential-backoff style delay.
	time.Sleep(50 * time.Millisecond)
	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial2 reconnect: %v", err)
	}
	defer conn2.Close()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomSize("room-reconnect") >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hub.RoomSize("room-reconnect") < 1 {
		t.Fatal("reconnect registration failed")
	}

	if err := hub.Broadcast("room-reconnect", map[string]any{"type": "danmaku", "data": "hello-2"}); err != nil {
		t.Fatal(err)
	}
	_ = conn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg2, err := conn2.ReadMessage()
	if err != nil {
		t.Fatalf("read after reconnect: %v", err)
	}
	var env map[string]any
	if err := json.Unmarshal(msg2, &env); err != nil {
		t.Fatal(err)
	}
	if env["data"] != "hello-2" {
		t.Fatalf("expected hello-2 after reconnect, got %v", env)
	}
}

func TestWebSocketMultiClientFanout(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "?roomId=room-fanout"

	var conns []*websocket.Conn
	for i := 0; i < 3; i++ {
		c, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		defer c.Close()
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomSize("room-fanout") >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	_ = hub.Broadcast("room-fanout", map[string]any{"type": "like", "data": map[string]any{"total": 9}})
	for i, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("client %d: %v", i, err)
		}
		if !strings.Contains(string(msg), `"total":9`) {
			t.Fatalf("client %d bad payload: %s", i, msg)
		}
	}
}
