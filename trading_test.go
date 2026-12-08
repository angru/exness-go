package exness

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestTradingSharedFixtures(t *testing.T) {
	data, err := tradingSubscription("synthetic-transactions-1")
	if err != nil {
		t.Fatal(err)
	}
	var got, want any
	_ = json.Unmarshal(data, &got)
	_ = json.Unmarshal(readFixture(t, "trading_subscription"), &want)
	a, _ := json.Marshal(got)
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Fatal("subscription contract mismatch")
	}
	decode := tradingDecoder("synthetic-transactions-1")
	event, err := decode(readFixture(t, "trading_snapshot"))
	if err != nil || event.Snapshot == nil || event.Snapshot.AccountState.Balance.String() != "12345678901234567890.123456789" {
		t.Fatalf("snapshot: %v", err)
	}
	for _, name := range []string{"transaction_balance", "transaction_rejected", "transaction_partial_close"} {
		event, err := decode(readFixture(t, name))
		if err != nil || event.Transaction == nil {
			t.Fatalf("%s: %v", name, err)
		}
		tr := event.Transaction
		switch name {
		case "transaction_balance":
			if tr.OperationID != nil || tr.Payload.AccountState == nil || tr.Payload.AccountState.Leverage != "100" || tr.Payload.Deals[0].Type != DealBalance {
				t.Fatal("balance transaction corrupted")
			}
		case "transaction_rejected":
			if tr.Status == nil || *tr.Status != "rejected" || tr.ErrorMessage == nil || len(tr.Payload.Orders) != 0 {
				t.Fatal("rejected result corrupted")
			}
		case "transaction_partial_close":
			if tr.Payload.Positions[0].Volume.String() != "0.005" || tr.Payload.Positions[0].State != "open" {
				t.Fatal("partial close corrupted")
			}
		}
	}
}

func TestTradingReconnectBoundary(t *testing.T) {
	for _, missingSnapshot := range []bool{false, true} {
		name := "fresh-snapshot"
		if missingSnapshot {
			name = "missing-snapshot"
		}
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			ids := make(chan string, 2)
			c := streamTestClient(t, "events", func(ctx context.Context, conn *websocket.Conn, id string) {
				count := calls.Add(1)
				ids <- id
				if count == 1 || !missingSnapshot {
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "trading_snapshot"))
				}
				if count == 1 {
					_ = conn.CloseNow()
					return
				}
				_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "transaction_rejected"))
				_ = conn.Close(1000, "")
			})
			var order []string
			for event, err := range c.StreamTrading(tickContext(t), TradingStreamOptions{MaxReconnects: 2, ReconnectDelay: time.Millisecond}) {
				if err != nil {
					var protocol *ProtocolError
					if !missingSnapshot || !errors.As(err, &protocol) {
						t.Fatal(err)
					}
					order = append(order, "error")
				} else if event.Snapshot != nil {
					order = append(order, "snapshot")
				} else if event.Gap != nil {
					order = append(order, "gap")
				} else if event.Transaction != nil {
					order = append(order, "transaction")
				} else {
					t.Fatal("empty successful event")
				}
			}
			expected := "snapshot,gap,snapshot,transaction"
			if missingSnapshot {
				expected = "snapshot,gap,error"
			}
			if strings.Join(order, ",") != expected || calls.Load() != 2 {
				t.Fatalf("wrong stream: %v, calls %d", order, calls.Load())
			}
			if <-ids == <-ids {
				t.Fatal("reused subscription id")
			}
		})
	}
}

func TestTradingSnapshotMessageLimit(t *testing.T) {
	const limit = 1024
	snapshot := string(readFixture(t, "trading_snapshot"))
	for _, tc := range []struct {
		name  string
		extra int
	}{
		{name: "at-limit"},
		{name: "one-byte-over", extra: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := []byte(snapshot + strings.Repeat(" ", limit+tc.extra-len(snapshot)))
			var connections atomic.Int32
			c := streamTestClient(t, "events", func(ctx context.Context, conn *websocket.Conn, _ string) {
				connections.Add(1)
				if err := conn.Write(ctx, websocket.MessageText, message); err != nil {
					t.Errorf("write %d-byte snapshot: %v", len(message), err)
					return
				}
				if tc.extra == 0 {
					_ = conn.Close(websocket.StatusNormalClosure, "")
				} else {
					<-conn.CloseRead(ctx).Done()
				}
			})
			options := TradingStreamOptions{
				MaxMessageBytes: limit,
				MaxReconnects:   2,
				ReconnectDelay:  time.Millisecond,
			}
			yields := 0
			for event, err := range c.StreamTrading(tickContext(t), options) {
				yields++
				if event.Gap != nil || event.Transaction != nil {
					t.Fatalf("unexpected stream event: %+v", event)
				}
				if tc.extra == 0 {
					if err != nil || event.Snapshot == nil {
						t.Fatalf("expected snapshot at size limit, got %+v, %v", event, err)
					}
				} else {
					var closed *StreamClosed
					if event.Snapshot != nil || !errors.As(err, &closed) || closed.Code != int(websocket.StatusMessageTooBig) {
						t.Fatalf("expected only close code 1009, got %+v, %v", event, err)
					}
				}
			}
			if count := connections.Load(); yields != 1 || count != 1 {
				t.Fatalf("got %d stream results and %d connections; want one of each", yields, count)
			}
		})
	}
}

const emptyTradingSnapshot = `{
		"event_type": "trading_state_snapshot",
		"payload": {
			"account_state": {"balance": "100.00", "equity": "100.00", "used_margin": "0.00"},
			"orders": [],
			"positions": []
		}
	}`

func TestTradingReconnectUsesRefreshedDiscovery(t *testing.T) {
	ctx := tickContext(t)
	snapshot := readFixture(t, "trading_snapshot")
	transaction := readFixture(t, "transaction_rejected")
	var initialConnections, refreshedConnections, discoveryCalls atomic.Int32
	initialIDs, refreshedIDs := make(chan string, 1), make(chan string, 1)

	serveTrading := func(connections *atomic.Int32, ids chan<- string, code websocket.StatusCode, frames ...[]byte) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/server-events/accounts/123456/ws/events" {
				t.Errorf("unexpected stream path: %q", r.URL.Path)
				http.NotFound(w, r)
				return
			}
			if connections.Add(1) != 1 {
				http.Error(w, "unexpected repeat connection", http.StatusBadRequest)
				return
			}
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept stream: %v", err)
				return
			}
			defer conn.CloseNow()
			messageType, data, err := conn.Read(ctx)
			if err != nil {
				t.Errorf("read subscription: %v", err)
				return
			}
			var payload struct {
				ID        string `json:"id"`
				Subscribe struct {
					Event string `json:"event"`
				} `json:"subscribe"`
			}
			if messageType != websocket.MessageText || json.Unmarshal(data, &payload) != nil ||
				payload.ID == "" || payload.Subscribe.Event != "transactions" {
				t.Error("invalid transactions subscription")
				return
			}
			ids <- payload.ID
			for _, frame := range frames {
				if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
					t.Errorf("write trading frame: %v", err)
					return
				}
			}
			_ = conn.Close(code, "")
		}
	}

	refreshed := httptest.NewTLSServer(serveTrading(&refreshedConnections, refreshedIDs, websocket.StatusNormalClosure, []byte(emptyTradingSnapshot), transaction))
	t.Cleanup(refreshed.Close)
	serveInitial := serveTrading(&initialConnections, initialIDs, websocket.StatusServiceRestart, snapshot)
	initial := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/trading/access-point" {
			serveInitial(w, r)
			return
		}
		host := refreshed.URL
		if discoveryCalls.Add(1) == 1 {
			host = "https://" + r.Host
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"access_point": host, "account_id": "123456"})
	}))
	t.Cleanup(initial.Close)
	c := tlsClient(t, initial, time.Second)

	var got []string
	for event, err := range c.StreamTrading(ctx, TradingStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Gap == nil && event.Transaction == nil:
			got = append(got, "snapshot "+event.Snapshot.AccountState.Balance.String())
		case event.Gap != nil && event.Snapshot == nil && event.Transaction == nil:
			if event.Gap.ReconnectAttempt != 1 || event.Gap.CloseCode == nil ||
				*event.Gap.CloseCode != int(websocket.StatusServiceRestart) {
				t.Fatalf("unexpected gap: %+v", event.Gap)
			}
			got = append(got, "gap")
			if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
				t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
			}
		case event.Transaction != nil && event.Snapshot == nil && event.Gap == nil:
			got = append(got, "transaction")
		default:
			t.Fatal("expected exactly one trading event variant")
		}
	}
	want := []string{"snapshot 12345678901234567890.123456789", "gap", "snapshot 100.00", "transaction"}
	if !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if first, second := initialConnections.Load(), refreshedConnections.Load(); first != 1 || second != 1 {
		t.Errorf("connections = (%d, %d), want (1, 1)", first, second)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery requests = %d, want 2", calls)
	}
	if len(initialIDs) != 1 || len(refreshedIDs) != 1 {
		t.Fatal("expected a transactions subscription on each server")
	}
	if <-initialIDs == <-refreshedIDs {
		t.Error("expected a fresh transactions subscription ID on the refreshed host")
	}
}

func TestTradingAcceptsSecondSnapshotOnSameConnection(t *testing.T) {
	frames := [][]byte{
		readFixture(t, "trading_snapshot"),
		[]byte(emptyTradingSnapshot),
		readFixture(t, "transaction_rejected"),
	}
	var subscriptions atomic.Int32
	c := streamTestClient(t, "events", func(ctx context.Context, conn *websocket.Conn, _ string) {
		subscriptions.Add(1)
		for _, frame := range frames {
			if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
				t.Errorf("write trading frame: %v", err)
				return
			}
		}
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})

	var got []string
	for event, err := range c.StreamTrading(tickContext(t), TradingStreamOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Transaction == nil && event.Gap == nil:
			snapshot := event.Snapshot
			switch {
			case len(snapshot.Positions) > 0 && len(snapshot.Orders) > 0:
				got = append(got, "populated snapshot")
			case len(snapshot.Positions) == 0 && len(snapshot.Orders) == 0 && snapshot.AccountState.Balance.String() == "100.00":
				got = append(got, "empty snapshot")
			default:
				t.Fatal("unexpected snapshot contents")
			}
		case event.Transaction != nil && event.Snapshot == nil && event.Gap == nil:
			transaction := event.Transaction
			if transaction.Status == nil || *transaction.Status != "rejected" || transaction.ErrorMessage == nil || *transaction.ErrorMessage != "SYNTHETIC_REJECTION" {
				t.Fatal("expected a rejected transaction")
			}
			got = append(got, "rejected transaction")
		default:
			t.Fatal("expected a trading snapshot or transaction without a gap")
		}
	}
	want := []string{"populated snapshot", "empty snapshot", "rejected transaction"}
	if !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if count := subscriptions.Load(); count != 1 {
		t.Errorf("subscriptions = %d, want 1", count)
	}
}

func TestTradingReconnectAcceptsEmptySnapshot(t *testing.T) {
	snapshot := readFixture(t, "trading_snapshot")
	emptySnapshot := []byte(emptyTradingSnapshot)
	rejected := readFixture(t, "transaction_rejected")
	var calls atomic.Int32
	c := streamTestClient(t, "events", func(ctx context.Context, conn *websocket.Conn, _ string) {
		if calls.Add(1) == 1 {
			_ = conn.Write(ctx, websocket.MessageText, snapshot)
			_ = conn.CloseNow()
			return
		}
		_ = conn.Write(ctx, websocket.MessageText, emptySnapshot)
		_ = conn.Write(ctx, websocket.MessageText, rejected)
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})

	var got []string
	for event, err := range c.StreamTrading(tickContext(t), TradingStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Gap == nil && event.Transaction == nil:
			snapshot := event.Snapshot
			switch {
			case len(snapshot.Orders) > 0 && len(snapshot.Positions) > 0:
				got = append(got, "populated snapshot")
			case len(snapshot.Orders) == 0 && len(snapshot.Positions) == 0:
				if snapshot.AccountState.Balance.String() != "100.00" {
					t.Fatal("wrong account balance in replacement snapshot")
				}
				got = append(got, "empty snapshot")
			default:
				t.Fatal("expected both trading lists to be populated or both to be empty")
			}
		case event.Gap != nil && event.Snapshot == nil && event.Transaction == nil:
			got = append(got, "gap")
		case event.Transaction != nil && event.Snapshot == nil && event.Gap == nil:
			if event.Transaction.Status == nil || *event.Transaction.Status != "rejected" {
				t.Fatal("expected a rejected transaction")
			}
			got = append(got, "transaction")
		default:
			t.Fatal("expected exactly one trading event variant")
		}
	}
	want := []string{"populated snapshot", "gap", "empty snapshot", "transaction"}
	if !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if count := calls.Load(); count != 2 {
		t.Errorf("connections = %d, want 2", count)
	}
}

func TestTradingCleanup(t *testing.T) {
	for _, mode := range []string{"cancel", "close-paused", "break"} {
		t.Run(mode, func(t *testing.T) {
			closed := make(chan struct{})
			c := streamTestClient(t, "events", func(ctx context.Context, conn *websocket.Conn, _ string) {
				_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "trading_snapshot"))
				<-conn.CloseRead(ctx).Done()
				close(closed)
			})
			ctx, cancel := context.WithCancel(tickContext(t))
			defer cancel()
			failures := 0
			for event, err := range c.StreamTrading(ctx, TradingStreamOptions{}) {
				if err != nil {
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					failures++
					continue
				}
				if event.Snapshot == nil {
					t.Fatal("missing snapshot")
				}
				if mode == "break" {
					break
				}
				if mode == "cancel" {
					cancel()
				} else {
					c.Close()
					awaitSignal(t, closed)
				}
			}
			awaitSignal(t, closed)
			if mode != "break" && failures != 1 {
				t.Fatal("missing cancellation")
			}
		})
	}
}

func TestTradingValidation(t *testing.T) {
	bad := []string{
		`bad JSON`, `[]`, `null`, `{}`,
		`{"event_type":"account_state_event","payload":{}}`,
		`{"event_type":"transaction_event"}`,
		`{"event_type":"transaction_event","payload":null}`,
		`{"event_type":"transaction_event","payload":[]}`,
		`{"event_type":"trading_state_snapshot","payload":{}}`,
		`{"event_type":"transaction_event","status":"unknown","payload":{}}`,
		`{"event_type":"transaction_event","operation_id":"bad","payload":{}}`,
		`{"event_type":"transaction_event","payload":{"orders":[{}]}}`,
		`{"event_type":"transaction_event","payload":{"positions":[{}]}}`,
		`{"event_type":"transaction_event","payload":{"deals":[{}]}}`,
		`{"event_type":"transaction_event","payload":{"orders":null}}`,
		`{"event_type":"transaction_event","payload":{"account_state":{"balance":"1","equity":"1","used_margin":"0"}}}`,
		`{"event_type":"transaction_event","payload":{"account_state":{"balance":1,"equity":"1","used_margin":"0","leverage":"100"}}}`,
		`{"id":"synthetic-transactions-1","code":3000}`,
	}
	for _, body := range bad {
		t.Run(body, func(t *testing.T) {
			decode := tradingDecoder("synthetic-transactions-1")
			if _, err := decode(readFixture(t, "trading_snapshot")); err != nil {
				t.Fatal(err)
			}
			_, err := decode([]byte(body))
			var protocol *ProtocolError
			if !errors.As(err, &protocol) {
				t.Fatalf("expected protocol error: %v", err)
			}
		})
	}
	decode := tradingDecoder("synthetic-transactions-1")
	if _, err := decode(readFixture(t, "transaction_rejected")); err == nil {
		t.Fatal("transaction accepted before baseline")
	}
	for _, id := range []string{"synthetic-transactions-1", "other"} {
		data, _ := json.Marshal(map[string]any{"id": id, "code": 3000, "error_message": "private details"})
		_, err := decode(data)
		var api *WebSocketAPIError
		var protocol *ProtocolError
		if err == nil || strings.Contains(err.Error(), "private details") {
			t.Fatal("missing or unsafe error")
		}
		if id == "other" && !errors.As(err, &protocol) || id != "other" && !errors.As(err, &api) {
			t.Fatal("incorrect correlation")
		}
	}
	for range 2 {
		if _, err := decode(readFixture(t, "trading_snapshot")); err != nil {
			t.Fatal(err)
		}
	}
	event, err := decode([]byte(`{"event_type":"transaction_event","payload":{}}`))
	if err != nil || event.Transaction.Status != nil || event.Transaction.Payload.AccountState != nil {
		t.Fatal("invented optional fields")
	}
}
