package exness

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func tickContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func tickTestClient(t *testing.T, handler func(context.Context, *websocket.Conn, string)) *Client {
	t.Helper()
	return streamTestClient(t, "ticks", handler)
}

func streamTestClient(t *testing.T, endpoint string, handler func(context.Context, *websocket.Conn, string)) *Client {
	t.Helper()
	event, names := "transactions", []string(nil)
	if endpoint == "ticks" {
		event, names = "ticks", []string{"EURUSD"}
	}
	return subscriptionTestClient(t, endpoint, event, names, handler)
}

func subscriptionTestClient(t *testing.T, endpoint, event string, names []string, handler func(context.Context, *websocket.Conn, string)) *Client {
	t.Helper()
	ctx := tickContext(t)
	var mu sync.Mutex
	var requests []*http.Request
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := r.Clone(r.Context())
		request.Body = nil
		mu.Lock()
		requests = append(requests, request)
		mu.Unlock()
		if r.URL.Path == "/v1/trading/access-point" {
			_ = json.NewEncoder(w).Encode(map[string]string{"access_point": "https://" + r.Host, "account_id": "123456"})
			return
		}
		if r.URL.Path != "/v1/server-events/accounts/123456/ws/"+endpoint {
			t.Errorf("wrong stream path %s", r.URL.Path)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		} // Cancellation may race subscription transmission.
		var payload struct {
			ID        string `json:"id"`
			Subscribe struct {
				Event       string   `json:"event"`
				Instruments []string `json:"instruments"`
			} `json:"subscribe"`
		}
		validSubscription := json.Unmarshal(data, &payload) == nil && payload.ID != ""
		validSubscription = validSubscription && payload.Subscribe.Event == event && slices.Equal(payload.Subscribe.Instruments, names)
		if !validSubscription {
			t.Error("invalid stream subscription")
			return
		}
		handler(ctx, conn, payload.ID)
	}))
	t.Cleanup(server.Close)
	c := tlsClient(t, server, time.Second)
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, request := range requests {
			verifyRequest(t, request)
		}
	})
	return c
}

func writeTick(ctx context.Context, conn *websocket.Conn) error {
	return conn.Write(ctx, websocket.MessageText, []byte(`{"instrument":"EURUSD","bid":1.08321,"ask":1.08331,"timestamp":"2026-11-19T10:00:00.123Z"}`))
}

func TestTickStreamHandshakePartialDataAndEarlyBreak(t *testing.T) {
	closed := make(chan struct{})
	c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
		if err := writeTick(ctx, conn); err != nil {
			t.Error(err)
			return
		}
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"instrument":"EURUSD","bid":1.2}`)); err != nil {
			return
		}
		<-conn.CloseRead(ctx).Done()
		close(closed)
	})
	count := 0
	for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		if event.Tick == nil || event.Gap != nil {
			t.Fatal("wrong event envelope")
		}
		count++
		if count == 1 && (event.Tick.Bid == nil || *event.Tick.Bid != 1.08321 || event.Tick.Timestamp == nil) {
			t.Fatal("invalid first tick")
		}
		if count == 2 {
			if event.Tick.Ask != nil || event.Tick.Timestamp != nil {
				t.Fatal("missing fields invented")
			}
			break
		}
	}
	if count != 2 {
		t.Fatal("missing ticks")
	}
	awaitSignal(t, closed)
}

func TestTickStreamUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx := tickContext(t)
	var discoveryCalls, refreshedConnections atomic.Int32
	closed := make(chan error, 1)
	refreshed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refreshedConnections.Add(1)
		if r.URL.Path != "/v1/server-events/accounts/123456/ws/ticks" {
			t.Errorf("unexpected refreshed host request path: %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		if _, _, err := conn.Read(ctx); err != nil {
			t.Error(err)
			return
		}
		if err := writeTick(ctx, conn); err != nil {
			t.Error(err)
			return
		}
		closed <- conn.Close(websocket.StatusNormalClosure, "")
	}))
	defer refreshed.Close()

	initial := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/trading/access-point" {
			t.Errorf("unexpected initial host request path: %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		host := refreshed.URL
		if discoveryCalls.Add(1) == 1 {
			host = "https://" + r.Host
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"access_point": host, "account_id": "123456"})
	}))
	defer initial.Close()
	c := tlsClient(t, initial, time.Second)

	if host, err := c.Discover(ctx, false); err != nil || host != initial.URL {
		t.Fatalf("initial Discover = %q, %v; want %q and no error", host, err, initial.URL)
	}
	if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
		t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
	}

	ticks := 0
	for event, err := range c.StreamTicks(ctx, []string{"EURUSD"}, TickStreamOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		if event.Gap != nil || event.Tick == nil || event.Tick.Bid == nil || *event.Tick.Bid != 1.08321 {
			t.Fatal("expected the tick from the refreshed host")
		}
		ticks++
	}
	if ticks != 1 {
		t.Fatalf("received %d ticks, want 1", ticks)
	}
	if calls := refreshedConnections.Load(); calls != 1 {
		t.Errorf("refreshed host received %d requests, want 1", calls)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", calls)
	}
	if err := awaitError(t, closed); err != nil {
		t.Errorf("normal WebSocket close: %v", err)
	}
}

func TestTickReconnectUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx := tickContext(t)
	var discoveryCalls, initialSubscriptions, refreshedSubscriptions atomic.Int32
	serveTicks := func(w http.ResponseWriter, r *http.Request, subscriptions *atomic.Int32, tick string, code websocket.StatusCode) {
		if r.URL.Path != "/v1/server-events/accounts/123456/ws/ticks" {
			t.Errorf("unexpected stream request path: %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		var payload struct {
			Subscribe struct {
				Event       string   `json:"event"`
				Instruments []string `json:"instruments"`
			} `json:"subscribe"`
		}
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Errorf("read subscription: %v", err)
			return
		}
		if json.Unmarshal(data, &payload) != nil || payload.Subscribe.Event != "ticks" ||
			!slices.Equal(payload.Subscribe.Instruments, []string{"EURUSD"}) {
			t.Error("invalid tick subscription")
			return
		}
		subscriptions.Add(1)
		if err := conn.Write(ctx, websocket.MessageText, []byte(tick)); err != nil {
			t.Errorf("write tick: %v", err)
			return
		}
		_ = conn.Close(code, "")
	}

	refreshed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveTicks(w, r, &refreshedSubscriptions, `{"instrument":"EURUSD","bid":1.2}`, websocket.StatusNormalClosure)
	}))
	defer refreshed.Close()
	initial := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/trading/access-point" {
			host := refreshed.URL
			if discoveryCalls.Add(1) == 1 {
				host = "https://" + r.Host
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"access_point": host, "account_id": "123456"})
			return
		}
		serveTicks(w, r, &initialSubscriptions, `{"instrument":"EURUSD","bid":1.1}`, websocket.StatusServiceRestart)
	}))
	defer initial.Close()
	c := tlsClient(t, initial, time.Second)

	var events []string
	options := TickStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}
	for event, err := range c.StreamTicks(ctx, []string{"EURUSD"}, options) {
		switch {
		case err != nil:
			t.Fatal(err)
		case event.Gap != nil:
			if event.Tick != nil || event.Gap.ReconnectAttempt != 1 || event.Gap.CloseCode == nil ||
				*event.Gap.CloseCode != int(websocket.StatusServiceRestart) {
				t.Fatalf("unexpected gap: %+v", event.Gap)
			}
			events = append(events, "gap")
			if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
				t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
			}
		case event.Tick != nil && event.Tick.Bid != nil:
			switch *event.Tick.Bid {
			case 1.1:
				events = append(events, "initial tick")
			case 1.2:
				events = append(events, "refreshed tick")
			default:
				t.Fatalf("unexpected tick bid: %v", *event.Tick.Bid)
			}
		default:
			t.Fatal("expected a tick with a bid or a gap")
		}
	}
	if want := []string{"initial tick", "gap", "refreshed tick"}; !slices.Equal(events, want) {
		t.Errorf("events = %v, want %v", events, want)
	}
	if first, second := initialSubscriptions.Load(), refreshedSubscriptions.Load(); first != 1 || second != 1 {
		t.Errorf("subscriptions = %d on initial host and %d on refreshed host, want 1 each", first, second)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", calls)
	}
}

func TestTickStreamReconnectBudgetAndGap(t *testing.T) {
	var mu sync.Mutex
	ids := make(map[string]bool)
	connections := 0
	c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, id string) {
		mu.Lock()
		connections++
		ids[id] = true
		mu.Unlock()
		_ = writeTick(ctx, conn)
		_ = conn.CloseNow()
	})
	options := TickStreamOptions{MaxReconnects: 4, ReconnectDelay: time.Millisecond, MaxReconnectDelay: 3 * time.Millisecond}
	wantDelays := []time.Duration{time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond, 3 * time.Millisecond}
	ticks, gaps, failures := 0, 0, 0
	for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, options) {
		if err != nil {
			var transport *TransportError
			if !errors.As(err, &transport) {
				t.Fatalf("unexpected error: %v", err)
			}
			failures++
			continue
		}
		if event.Tick != nil {
			ticks++
			continue
		}
		gaps++
		if event.Gap == nil || event.Gap.ReconnectAttempt != gaps || event.Gap.CloseCode == nil || *event.Gap.CloseCode != 1006 {
			t.Fatal("wrong gap")
		}
		if gaps > len(wantDelays) {
			t.Fatalf("unexpected gap for reconnect %d", gaps)
		}
		if want := wantDelays[gaps-1]; event.Gap.Delay != want {
			t.Fatalf("reconnect %d delay = %s, want %s", gaps, event.Gap.Delay, want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if ticks != 5 || gaps != len(wantDelays) || failures != 1 || connections != 5 || len(ids) != 5 {
		t.Fatalf("ticks=%d gaps=%d errors=%d connections=%d ids=%d", ticks, gaps, failures, connections, len(ids))
	}
}

func TestTickStreamReconnectCloseCodes(t *testing.T) {
	for _, tt := range []struct {
		code          websocket.StatusCode
		subscriptions int32
		events        []string
	}{
		{1001, 2, []string{"gap", "tick"}},
		{1011, 2, []string{"gap", "tick"}},
		{1012, 2, []string{"gap", "tick"}},
		{1008, 1, []string{"closed"}},
	} {
		t.Run(tt.code.String(), func(t *testing.T) {
			var subscriptions atomic.Int32
			c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
				if subscriptions.Add(1) == 1 {
					_ = conn.Close(tt.code, "")
					return
				}
				if err := writeTick(ctx, conn); err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close(websocket.StatusNormalClosure, "")
			})

			var events []string
			options := TickStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}
			for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, options) {
				switch {
				case err != nil:
					var closed *StreamClosed
					if event.Gap != nil || event.Tick != nil || !errors.As(err, &closed) || closed.Code != int(tt.code) {
						t.Fatalf("unexpected terminal event: %+v, error: %v", event, err)
					}
					events = append(events, "closed")
				case event.Gap != nil:
					if event.Tick != nil || event.Gap.CloseCode == nil || *event.Gap.CloseCode != int(tt.code) {
						t.Fatalf("unexpected gap: %+v", event.Gap)
					}
					events = append(events, "gap")
				case event.Tick != nil:
					events = append(events, "tick")
				default:
					t.Fatal("empty stream event")
				}
			}
			if !slices.Equal(events, tt.events) {
				t.Errorf("events = %v, want %v", events, tt.events)
			}
			if got := subscriptions.Load(); got != tt.subscriptions {
				t.Errorf("subscriptions = %d, want %d", got, tt.subscriptions)
			}
		})
	}
}

func TestTickStreamClosePolicy(t *testing.T) {
	for _, code := range []websocket.StatusCode{1000, 1008, 1009, 1013} {
		t.Run(code.String(), func(t *testing.T) {
			var calls atomic.Int32
			c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
				calls.Add(1)
				_ = conn.Close(code, "private server reason")
			})
			failures := 0
			for _, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxReconnects: 3}) {
				failures++
				var closed *StreamClosed
				if !errors.As(err, &closed) || closed.Code != int(code) || strings.Contains(err.Error(), "private") {
					t.Fatalf("close error: %v", err)
				}
			}
			expected := 1
			if code == 1000 {
				expected = 0
			}
			if failures != expected || calls.Load() != 1 {
				t.Fatal("terminal close retried or lost")
			}
		})
	}
}

func TestTickStreamProtocolAndSubscriptionErrors(t *testing.T) {
	for _, body := range []string{`[]`, `{}`, `bad JSON`, `{"instrument":"XAUUSD"}`, `{"instrument":"EURUSD","bid":"1.2"}`, `{"instrument":"EURUSD","bid":1e999}`, `subscription-error`} {
		t.Run(body, func(t *testing.T) {
			var calls atomic.Int32
			c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, id string) {
				calls.Add(1)
				message := []byte(body)
				if body == "subscription-error" {
					message, _ = json.Marshal(map[string]any{"id": id, "code": 3000, "error_message": "private details"})
				}
				_ = conn.Write(ctx, websocket.MessageText, message)
				<-conn.CloseRead(ctx).Done()
			})
			failures := 0
			for _, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxReconnects: 2}) {
				failures++
				var protocol *ProtocolError
				var api *WebSocketAPIError
				if !errors.As(err, &protocol) && !errors.As(err, &api) {
					t.Fatalf("wrong protocol error: %v", err)
				}
				if strings.Contains(err.Error(), "private") {
					t.Fatal("error exposed message")
				}
			}
			if failures != 1 || calls.Load() != 1 {
				t.Fatal("protocol failure retried")
			}
		})
	}
}

func TestTickHandshakeFailureAndNoRedirect(t *testing.T) {
	for _, status := range []int{307, 401, 429, 503, 101} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls, forwarded atomic.Int32
			target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { forwarded.Add(1) }))
			defer target.Close()
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/trading/access-point" {
					_ = json.NewEncoder(w).Encode(map[string]string{"access_point": "https://" + r.Host})
					return
				}
				calls.Add(1)
				w.Header().Set("Location", target.URL)
				w.Header().Set("Retry-After", "10")
				w.WriteHeader(status)
			}))
			defer server.Close()
			c := tlsClient(t, server, time.Second)
			results := 0
			for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxReconnects: 2}) {
				results++
				if event.Tick != nil || event.Gap != nil {
					t.Fatal("handshake failure yielded a tick or gap")
				}
				if status == 101 {
					var protocol *ProtocolError
					if !errors.As(err, &protocol) {
						t.Fatalf("invalid handshake: %v", err)
					}
					continue
				}
				var api *APIError
				if !errors.As(err, &api) || api.StatusCode != status || api.RetryAfter != "10" {
					t.Fatalf("wrong handshake error %v", err)
				}
			}
			if results != 1 {
				t.Errorf("handshake yielded %d results, want 1", results)
			}
			if calls.Load() != 1 || forwarded.Load() != 0 {
				t.Fatal("handshake retried or credentials forwarded")
			}
		})
	}
}

func TestTickHandshakeCancellation(t *testing.T) {
	for _, mode := range []string{"cancel-context", "close-client"} {
		t.Run(mode, func(t *testing.T) {
			entered, released := make(chan struct{}), make(chan struct{})
			var handshakes atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/trading/access-point":
					_ = json.NewEncoder(w).Encode(map[string]string{"access_point": "https://" + r.Host})
				case "/v1/server-events/accounts/123456/ws/ticks":
					if handshakes.Add(1) == 1 {
						defer close(released)
						close(entered)
					}
					<-r.Context().Done()
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			defer server.CloseClientConnections()
			c := tlsClient(t, server, time.Second)
			ctx, cancel := context.WithCancel(tickContext(t))
			defer cancel()

			done := make(chan struct{})
			var results, ticks, gaps int
			var streamErr error
			go func() {
				defer close(done)
				for event, err := range c.StreamTicks(ctx, []string{"EURUSD"}, TickStreamOptions{
					MaxReconnects: 2,
				}) {
					results++
					streamErr = err
					if event.Tick != nil {
						ticks++
					}
					if event.Gap != nil {
						gaps++
					}
				}
			}()

			awaitSignal(t, entered)
			if mode == "cancel-context" {
				cancel()
			} else {
				c.Close()
			}
			awaitSignal(t, released)
			awaitSignal(t, done)
			if results != 1 || !errors.Is(streamErr, context.Canceled) {
				t.Errorf("got %d results with final error %v, want one cancellation error", results, streamErr)
			}
			if ticks != 0 || gaps != 0 {
				t.Errorf("got %d ticks and %d gaps, want none", ticks, gaps)
			}
			if got := handshakes.Load(); got != 1 {
				t.Errorf("got %d handshake requests, want 1", got)
			}
		})
	}
}

func TestTickCancellationAndClientClose(t *testing.T) {
	for _, mode := range []string{"cancel-read", "close-read", "close-paused", "cancel-backoff", "break-gap"} {
		t.Run(mode, func(t *testing.T) {
			entered, closed := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
				calls.Add(1)
				close(entered)
				if mode == "cancel-backoff" || mode == "break-gap" {
					_ = conn.CloseNow()
					close(closed)
					return
				}
				if mode == "close-paused" {
					_ = writeTick(ctx, conn)
				}
				<-conn.CloseRead(ctx).Done()
				close(closed)
			})
			ctx, cancel := context.WithCancel(tickContext(t))
			defer cancel()
			result := make(chan error, 1)
			go func() {
				for event, err := range c.StreamTicks(ctx, []string{"EURUSD"}, TickStreamOptions{MaxReconnects: 2, ReconnectDelay: 30 * time.Second}) {
					if err != nil {
						result <- err
						return
					}
					if event.Gap != nil {
						if mode == "break-gap" {
							break
						}
						cancel()
					}
					if event.Tick != nil && mode == "close-paused" {
						c.Close()
						awaitSignal(t, closed)
					}
				}
				result <- nil
			}()
			awaitSignal(t, entered)
			if mode == "cancel-read" {
				cancel()
			}
			if mode == "close-read" {
				c.Close()
			}
			err := awaitError(t, result)
			if mode == "break-gap" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation: %v", err)
			}
			awaitSignal(t, closed)
			if calls.Load() != 1 {
				t.Fatal("canceled stream reconnected")
			}
		})
	}

	t.Run("close-backoff", func(t *testing.T) {
		ctx := tickContext(t)
		var requests atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/trading/access-point" {
				_ = json.NewEncoder(w).Encode(map[string]string{"access_point": "https://" + r.Host, "account_id": "123456"})
				return
			}
			requests.Add(1)
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.CloseNow()
			_, _, _ = conn.Read(ctx)
		}))
		t.Cleanup(server.Close)
		c := tlsClient(t, server, time.Second)
		gap := make(chan struct{}, 1)
		result := make(chan error, 1)
		go func() {
			options := TickStreamOptions{MaxReconnects: 1, ReconnectDelay: 30 * time.Second}
			var terminalErr error
			for event, err := range c.StreamTicks(ctx, []string{"EURUSD"}, options) {
				if event.Gap != nil {
					gap <- struct{}{}
				}
				terminalErr = err
			}
			result <- terminalErr
		}()
		awaitSignal(t, gap)
		c.Close()
		if err := awaitError(t, result); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation during reconnect delay: %v", err)
		}
		if got := requests.Load(); got != 1 {
			t.Fatalf("WebSocket requests = %d, want 1", got)
		}
	})
}

func TestTickMessageLimitAndSlowConsumer(t *testing.T) {
	t.Run("limit", func(t *testing.T) {
		const limit = 1024
		const tick = `{"instrument":"EURUSD","bid":1.2}`
		atLimit := tick + strings.Repeat(" ", limit-len(tick))
		var connections atomic.Int32
		c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
			connections.Add(1)
			for _, message := range []string{atLimit, atLimit + " "} {
				if err := conn.Write(ctx, websocket.MessageText, []byte(message)); err != nil {
					t.Errorf("write %d-byte tick: %v", len(message), err)
					return
				}
			}
			<-conn.CloseRead(ctx).Done()
		})
		ticks, failures := 0, 0
		for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxMessageBytes: limit, MaxReconnects: 2}) {
			if event.Gap != nil {
				t.Error("message size limit produced a gap")
				continue
			}
			if err != nil {
				failures++
				var closed *StreamClosed
				if ticks != 1 || event.Tick != nil || !errors.As(err, &closed) || closed.Code != 1009 {
					t.Fatalf("expected close code 1009 after one tick, got %v after %d ticks", err, ticks)
				}
				continue
			}
			if event.Tick == nil || event.Tick.Bid == nil || *event.Tick.Bid != 1.2 {
				t.Fatalf("expected tick at size limit, got %+v", event)
			}
			ticks++
		}
		if count := connections.Load(); ticks != 1 || failures != 1 || count != 1 {
			t.Fatalf("got %d ticks, %d errors, and %d connections; want one of each", ticks, failures, count)
		}
	})
	t.Run("twice limit", func(t *testing.T) {
		const limit = 1024
		const tick = `{"instrument":"EURUSD","bid":1.2}`
		message := tick + strings.Repeat(" ", 2*limit-len(tick))
		var connections atomic.Int32
		c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
			connections.Add(1)
			if err := conn.Write(ctx, websocket.MessageText, []byte(message)); err != nil {
				t.Errorf("write %d-byte tick: %v", len(message), err)
				return
			}
			<-conn.CloseRead(ctx).Done()
		})
		failures := 0
		for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxMessageBytes: limit, MaxReconnects: 2}) {
			if event.Tick != nil || event.Gap != nil {
				t.Errorf("oversized message produced a tick or gap: %+v", event)
			}
			var closed *StreamClosed
			if !errors.As(err, &closed) || closed.Code != 1009 {
				t.Errorf("expected close code 1009, got %T: %v", err, err)
				continue
			}
			failures++
		}
		if count := connections.Load(); failures != 1 || count != 1 {
			t.Fatalf("got %d close errors and %d connections; want one of each", failures, count)
		}
	})
	t.Run("slow", func(t *testing.T) {
		sent := make(chan struct{})
		c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
			conn.CloseRead(ctx) // Read control frames while Ping waits for the matching pong.
			if err := conn.Ping(ctx); err != nil {
				t.Error(err)
				return
			}
			for i := range 50 {
				body, _ := json.Marshal(map[string]any{"instrument": "EURUSD", "bid": i})
				if conn.Write(ctx, websocket.MessageText, body) != nil {
					return
				}
			}
			close(sent)
			_ = conn.Close(1000, "")
		})
		count := 0
		for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{}) {
			if err != nil {
				t.Fatal(err)
			}
			if event.Tick == nil || event.Tick.Bid == nil || *event.Tick.Bid != float64(count) {
				t.Fatal("tick order changed")
			}
			if count == 0 {
				awaitSignal(t, sent)
			}
			count++
		}
		if count != 50 {
			t.Fatal("ticks were lost")
		}
	})
}

func TestTickOptionsBeforeNetwork(t *testing.T) {
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		t.Error("invalid input made request")
		return nil, errors.New("unexpected request")
	})
	for _, options := range []TickStreamOptions{{MaxReconnects: -1}, {MaxReconnects: 1001}, {ReconnectDelay: -1}, {OpenTimeout: -1}, {MaxReconnectDelay: -1}, {ReconnectDelay: time.Hour}, {MaxMessageBytes: -1}, {MaxMessageBytes: 17 << 20}} {
		count := 0
		for _, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, options) {
			count++
			if err == nil {
				t.Fatal("invalid option accepted")
			}
		}
		if count != 1 {
			t.Fatal("expected one error")
		}
	}
	for _, names := range [][]string{nil, {""}, {"EURUSD", "EURUSD"}, {"bad/name"}} {
		for _, err := range c.StreamTicks(tickContext(t), names, TickStreamOptions{}) {
			if err == nil {
				t.Fatal("invalid instruments accepted")
			}
		}
	}
	for _, err := range c.StreamTicks(nil, []string{"EURUSD"}, TickStreamOptions{}) {
		if err == nil {
			t.Fatal("nil context accepted")
		}
	}
	c.Close()
	for _, err := range c.StreamTicks(context.Background(), []string{"EURUSD"}, TickStreamOptions{}) {
		if err == nil {
			t.Fatal("closed client accepted")
		}
	}
}

func TestTickUntrustedCertificateIsTerminal(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("untrusted TLS endpoint received a request")
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	transport := &http.Transport{} // Deliberately do not trust the test certificate.
	defer transport.CloseIdleConnections()
	var calls int
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gateway.example" {
			body, _ := json.Marshal(map[string]string{"access_point": server.URL})
			return response(200, string(body)), nil
		}
		calls++
		return transport.RoundTrip(r)
	})
	failures := 0
	for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{MaxReconnects: 2}) {
		var verification *tls.CertificateVerificationError
		if event.Gap != nil || !errors.As(err, &verification) {
			t.Fatalf("expected terminal certificate error, got %v", err)
		}
		failures++
	}
	if calls != 1 || failures != 1 {
		t.Fatal("certificate failure retried or lost")
	}
}

func TestTickOpenTimeout(t *testing.T) {
	t.Run("handshake", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/trading/access-point" {
				_ = json.NewEncoder(w).Encode(map[string]string{"access_point": "https://" + r.Host})
				return
			}
			<-r.Context().Done()
		}))
		defer server.Close()
		c := tlsClient(t, server, time.Second)
		failures := 0
		for _, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{OpenTimeout: 100 * time.Millisecond}) {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected handshake deadline, got %v", err)
			}
			failures++
		}
		if failures != 1 {
			t.Fatal("missing handshake timeout")
		}
	})
	t.Run("does-not-limit-stream", func(t *testing.T) {
		c := tickTestClient(t, func(ctx context.Context, conn *websocket.Conn, _ string) {
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			_ = writeTick(ctx, conn)
			_ = conn.Close(1000, "")
		})
		count := 0
		for event, err := range c.StreamTicks(tickContext(t), []string{"EURUSD"}, TickStreamOptions{OpenTimeout: 300 * time.Millisecond}) {
			if err != nil || event.Tick == nil {
				t.Fatalf("stream inherited handshake deadline: %v", err)
			}
			count++
		}
		if count != 1 {
			t.Fatal("missing delayed tick")
		}
	})
}

func TestTickDialRetryAndSubscriptionLimit(t *testing.T) {
	for _, mode := range []string{"dial", "subscription-limit", "subscription-at-limit", "discovery", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			calls, discovery, gaps, failures := 0, 0, 0, 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "gateway.example" {
					discovery++
					if mode == "discovery" {
						return nil, io.ErrUnexpectedEOF
					}
					return discoveryResponse(), nil
				}
				calls++
				return nil, io.ErrUnexpectedEOF
			})
			options := TickStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}
			instruments := []string{"EURUSD"}
			if mode == "subscription-limit" || mode == "subscription-at-limit" {
				data, _, err := tickSubscription(instruments, strings.Repeat("0", 32))
				if err != nil {
					t.Fatal(err)
				}
				options.MaxMessageBytes = int64(len(data))
				if mode == "subscription-limit" {
					options.MaxMessageBytes--
				}
			}
			ctx, cancel := context.WithCancel(tickContext(t))
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			for event, err := range c.StreamTicks(ctx, instruments, options) {
				if err != nil {
					if mode == "subscription-limit" && (err.Error() != "subscription exceeds MaxMessageBytes" || event.Gap != nil || event.Tick != nil) {
						t.Fatalf("unexpected subscription limit result: event=%+v err=%v", event, err)
					}
					failures++
					continue
				}
				if event.Gap == nil || event.Gap.CloseCode != nil || event.Gap.ReconnectAttempt != 1 {
					t.Fatal("invalid pre-connection gap")
				}
				gaps++
			}
			wantCalls, wantGaps, wantDiscovery := 0, 0, 1
			if mode == "dial" || mode == "subscription-at-limit" {
				wantCalls, wantGaps = 2, 1
			}
			if mode == "canceled" || mode == "subscription-limit" {
				wantDiscovery = 0
			}
			if calls != wantCalls || gaps != wantGaps || discovery != wantDiscovery || failures != 1 {
				t.Fatalf("calls=%d gaps=%d discovery=%d errors=%d", calls, gaps, discovery, failures)
			}
		})
	}
}

func TestTickHeartbeat(t *testing.T) {
	for _, respond := range []bool{true, false} {
		name := "missing-pong"
		if respond {
			name = "pong"
		}
		t.Run(name, func(t *testing.T) {
			ctx := tickContext(t)
			pinged := make(chan struct{}, 1)
			closed := make(chan struct{})
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OnPingReceived: func(context.Context, []byte) bool {
					select {
					case pinged <- struct{}{}:
					default:
					}
					return respond
				}})
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.CloseNow()
				<-conn.CloseRead(ctx).Done()
				close(closed)
			}))
			defer server.Close()
			conn, _, err := websocket.Dial(ctx, server.URL, &websocket.DialOptions{HTTPClient: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			readCtx := conn.CloseRead(ctx)
			stop := tickHeartbeat(ctx, conn, 10*time.Millisecond, 100*time.Millisecond)
			defer stop()
			awaitSignal(t, pinged)
			if respond {
				// Repeated pings prove pong processing keeps the connection alive.
				awaitSignal(t, pinged)
				if readCtx.Err() != nil {
					t.Fatal("heartbeat closed a responsive connection")
				}
				stop()
				_ = conn.CloseNow()
			}
			awaitSignal(t, closed)
			awaitSignal(t, readCtx.Done())
		})
	}
}
