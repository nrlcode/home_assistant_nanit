package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/sacOO7/gowebsocket"
)

func TestExpiredStreamRequestsReleaseResponseHandlers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade := websocket.Upgrader{}
		s, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer s.Close()
		for {
			if _, _, err := s.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	socket := gowebsocket.New("ws" + strings.TrimPrefix(server.URL, "http"))
	var err error
	socket.Conn, _, err = socket.WebsocketDialer.Dial(socket.Url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Conn.Close()
	conn := NewWebsocketConnection(&socket)
	for _, cancelEarly := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		req := &Request{}
		await := conn.SendRequestContext(ctx, RequestType_PUT_STREAMING, req)
		late := conn.resHandlers[req.GetId()].HandleResponse
		if cancelEarly {
			cancel()
		}
		_, err = await(10 * time.Millisecond)
		cancel()
		if err == nil || (cancelEarly && !errors.Is(err, context.Canceled)) {
			t.Fatalf("unexpected await result %v", err)
		}
		if len(conn.resHandlers) != 0 {
			t.Fatal("timed-out camera request leaked a response handler")
		}
		// The read loop may already have picked up the handler before cancellation.
		late(&Response{})
		late(&Response{})
	}
}
