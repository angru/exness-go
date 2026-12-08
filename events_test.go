package exness

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Keep typed public adapters exercised while sharing integration scenarios.
func testServerStream(c *Client, ctx context.Context, kind string, names []string, options ServerStreamOptions) iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		switch kind {
		case "account_state":
			for event, err := range c.StreamAccountState(ctx, options) {
				var value any = event.AccountState
				if event.Gap != nil {
					value = event.Gap
				}
				if !yield(value, err) {
					return
				}
			}
		case "instruments", "all":
			// StreamInstruments must copy its input before the iterator starts.
			stream := c.StreamInstruments(ctx, names, options)
			names[0] = "XAUUSD"
			for event, err := range stream {
				var value any = event.Instrument
				if event.Gap != nil {
					value = event.Gap
				}
				if !yield(value, err) {
					return
				}
			}
		case "hmr":
			stream := c.StreamHMR(ctx, names, options)
			names[0] = "XAUUSD"
			for event, err := range stream {
				var value any = event.Snapshot
				if event.Update != nil {
					value = event.Update
				}
				if event.Gap != nil {
					value = event.Gap
				}
				if !yield(value, err) {
					return
				}
			}
		}
	}
}

func serverFixture(kind string) string {
	return map[string]string{"account_state": "account_state_event", "instruments": "instrument_new", "all": "instrument_new", "hmr": "hmr_snapshot"}[kind]
}

func TestServerSubscriptionsRecoveryAndFixtures(t *testing.T) {
	for _, kind := range []string{"account_state", "instruments", "all", "hmr"} {
		t.Run(kind, func(t *testing.T) {
			event, names := kind, []string{"EURUSD"}
			if kind == "all" {
				event, names = "instruments", []string{"all"}
			}
			if kind == "account_state" {
				names = nil
			}
			fixture := kind + "_subscription"
			if kind == "all" {
				fixture = "instruments_all_subscription"
			}
			data, err := eventSubscription(event, names)("synthetic-events-1")
			if err != nil {
				t.Fatal(err)
			}
			var got, want any
			_ = json.Unmarshal(data, &got)
			_ = json.Unmarshal(readFixture(t, fixture), &want)
			a, _ := json.Marshal(got)
			b, _ := json.Marshal(want)
			if string(a) != string(b) {
				t.Fatal("subscription fixture mismatch")
			}
			var calls atomic.Int32
			ids := make(chan string, 2)
			expectedNames := append([]string(nil), names...)
			c := subscriptionTestClient(t, "events", event, expectedNames, func(ctx context.Context, conn *websocket.Conn, id string) {
				count := calls.Add(1)
				ids <- id
				_ = conn.Write(ctx, websocket.MessageText, readFixture(t, serverFixture(kind)))
				if count == 1 {
					_ = conn.CloseNow()
					return
				}
				if kind == "hmr" {
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "hmr_update"))
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "hmr_empty_snapshot"))
				} else if event == "instruments" {
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "instrument_upd"))
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "instrument_del"))
				}
				_ = conn.Close(1000, "")
			})
			var rows []any
			for value, err := range testServerStream(c, tickContext(t), kind, names, ServerStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
				if err != nil {
					t.Fatal(err)
				}
				rows = append(rows, value)
			}
			if calls.Load() != 2 || <-ids == <-ids {
				t.Fatal("reconnect subscription not fresh")
			}
			gap, ok := rows[1].(*ServerStreamGap)
			if !ok || gap.ReconnectAttempt != 1 {
				t.Fatal("missing gap")
			}
			switch kind {
			case "account_state":
				event := rows[2].(*AccountStateEvent)
				if len(rows) != 3 || event.Payload.AccountState.Balance.String() != "12345678901234567890.123456789" {
					t.Fatal("account precision lost")
				}
			case "hmr":
				snapshot := rows[2].(*HmrSnapshot)
				if snapshot.Periods[0].StartTime != "2026-11-19 11:00:00" || snapshot.Periods[1].StartTime != "Mon, 13:00:00" || len(snapshot.Periods[0].Instruments) != 2 {
					t.Fatal("schedule or period instruments changed")
				}
				update := rows[3].(*HmrUpdate)
				if len(update.RemovedPeriodIDs) != 2 || update.RemovedPeriodIDs[1] != "999" || len(rows[4].(*HmrSnapshot).Periods) != 0 {
					t.Fatal("invalid update or empty baseline")
				}
			default:
				if rows[0].(*InstrumentEvent).Action != "new" || rows[3].(*InstrumentEvent).Action != "upd" || rows[4].(*InstrumentEvent).Action != "del" {
					t.Fatal("lost lifecycle action")
				}
			}
		})
	}
}

func TestHMRSubscriptionSizeBoundary(t *testing.T) {
	instruments := []string{"EURUSD", "XAUUSD"}
	subscription, err := eventSubscription("hmr", instruments)(strings.Repeat("0", 32))
	if err != nil {
		t.Fatal(err)
	}

	discoveryErr := errors.New("discovery transport failure")
	for _, tt := range []struct {
		name      string
		limit     int64
		wantCalls int
	}{
		{"one byte below size", int64(len(subscription) - 1), 0},
		{"exact size", int64(len(subscription)), 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			client := makeClient(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodGet || r.URL.Path != "/v1/trading/access-point" {
					t.Errorf("unexpected transport request: %s %s", r.Method, r.URL.Path)
				}
				return nil, discoveryErr
			})

			errorsSeen := 0
			for event, err := range client.StreamHMR(t.Context(), instruments, ServerStreamOptions{
				MaxMessageBytes: tt.limit,
				MaxReconnects:   1,
			}) {
				if event != (HmrStreamEvent{}) || err == nil {
					t.Fatalf("expected only an error, got event %+v, error %v", event, err)
				}
				errorsSeen++
				if tt.wantCalls == 0 {
					if err.Error() != "subscription exceeds MaxMessageBytes" {
						t.Errorf("unexpected size error: %v", err)
					}
				} else if !errors.Is(err, discoveryErr) {
					t.Errorf("expected discovery transport error, got %v", err)
				}
			}
			if errorsSeen != 1 || calls != tt.wantCalls {
				t.Errorf("got %d errors and %d transport calls, want 1 error and %d transport calls", errorsSeen, calls, tt.wantCalls)
			}
		})
	}
}

func TestHMRAcceptsSecondSnapshotOnSameConnection(t *testing.T) {
	frames := [][]byte{
		readFixture(t, "hmr_snapshot"),
		readFixture(t, "hmr_empty_snapshot"),
		readFixture(t, "hmr_update"),
	}
	var calls atomic.Int32
	c := subscriptionTestClient(t, "events", "hmr", []string{"EURUSD"}, func(ctx context.Context, conn *websocket.Conn, _ string) {
		calls.Add(1)
		for _, frame := range frames {
			if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
				t.Errorf("write HMR fixture: %v", err)
				return
			}
		}
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})

	var got []string
	for event, err := range c.StreamHMR(tickContext(t), []string{"EURUSD"}, ServerStreamOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Update == nil && event.Gap == nil:
			if len(event.Snapshot.Periods) == 0 {
				got = append(got, "empty snapshot")
			} else {
				got = append(got, "snapshot")
			}
		case event.Update != nil && event.Snapshot == nil && event.Gap == nil:
			got = append(got, "update")
		default:
			t.Fatal("expected an HMR snapshot or update without a gap")
		}
	}
	want := []string{"snapshot", "empty snapshot", "update"}
	if !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if count := calls.Load(); count != 1 {
		t.Errorf("subscriptions = %d, want 1", count)
	}
}

func TestHMRReconnectRequiresSnapshot(t *testing.T) {
	var calls atomic.Int32
	c := subscriptionTestClient(t, "events", "hmr", []string{"EURUSD"}, func(ctx context.Context, conn *websocket.Conn, _ string) {
		if calls.Add(1) == 1 {
			_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "hmr_snapshot"))
			_ = conn.CloseNow()
		} else {
			_ = conn.Write(ctx, websocket.MessageText, readFixture(t, "hmr_update"))
			<-conn.CloseRead(ctx).Done()
		}
	})
	snapshots, gaps, failures := 0, 0, 0
	for event, err := range c.StreamHMR(tickContext(t), []string{"EURUSD"}, ServerStreamOptions{MaxReconnects: 3, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			var protocol *ProtocolError
			if !errors.As(err, &protocol) || !strings.Contains(err.Error(), "before HMR snapshot") {
				t.Fatal(err)
			}
			failures++
		} else if event.Gap != nil {
			gaps++
		} else if event.Snapshot != nil {
			snapshots++
		}
	}
	if snapshots != 1 || gaps != 1 || failures != 1 || calls.Load() != 2 {
		t.Fatal("snapshot gate not reset")
	}
}

func TestHMRReconnectAcceptsEmptySnapshot(t *testing.T) {
	snapshot := readFixture(t, "hmr_snapshot")
	emptySnapshot := readFixture(t, "hmr_empty_snapshot")
	update := readFixture(t, "hmr_update")
	var calls atomic.Int32
	c := subscriptionTestClient(t, "events", "hmr", []string{"EURUSD"}, func(ctx context.Context, conn *websocket.Conn, _ string) {
		if calls.Add(1) == 1 {
			_ = conn.Write(ctx, websocket.MessageText, snapshot)
			_ = conn.CloseNow()
			return
		}
		_ = conn.Write(ctx, websocket.MessageText, emptySnapshot)
		_ = conn.Write(ctx, websocket.MessageText, update)
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})

	var got []string
	for event, err := range c.StreamHMR(tickContext(t), []string{"EURUSD"}, ServerStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Gap == nil && event.Update == nil:
			if len(event.Snapshot.Periods) == 0 {
				got = append(got, "empty snapshot")
			} else {
				got = append(got, "snapshot")
			}
		case event.Gap != nil && event.Snapshot == nil && event.Update == nil:
			got = append(got, "gap")
		case event.Update != nil && event.Snapshot == nil && event.Gap == nil:
			got = append(got, "update")
		default:
			t.Fatal("expected exactly one HMR event variant")
		}
	}
	want := []string{"snapshot", "gap", "empty snapshot", "update"}
	if !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if count := calls.Load(); count != 2 {
		t.Errorf("subscriptions = %d, want 2", count)
	}
}

func TestHMRReconnectUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx, cancel := context.WithCancel(tickContext(t))
	defer cancel()
	names := []string{"EURUSD"}
	snapshot := readFixture(t, "hmr_snapshot")
	emptySnapshot := readFixture(t, "hmr_empty_snapshot")
	update := readFixture(t, "hmr_update")
	refreshedDiscovery := make(chan struct{})
	closed := make(chan error, 1)
	var discoveryCalls, initialConnections, refreshedConnections atomic.Int32
	initialIDs, refreshedIDs := make(chan string, 1), make(chan string, 1)

	serveHMR := func(connections *atomic.Int32, ids chan<- string, frames ...[]byte) http.HandlerFunc {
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
				t.Error(err)
				return
			}
			defer conn.CloseNow()
			messageType, data, err := conn.Read(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			var payload struct {
				ID        string `json:"id"`
				Subscribe struct {
					Event       string   `json:"event"`
					Instruments []string `json:"instruments"`
				} `json:"subscribe"`
			}
			if messageType != websocket.MessageText || json.Unmarshal(data, &payload) != nil ||
				payload.ID == "" || payload.Subscribe.Event != "hmr" || !slices.Equal(payload.Subscribe.Instruments, names) {
				t.Error("invalid HMR subscription")
				return
			}
			ids <- payload.ID
			for _, frame := range frames {
				if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
					t.Error(err)
					return
				}
			}
			if connections == &initialConnections {
				select {
				case <-refreshedDiscovery:
				case <-ctx.Done():
				}
				return
			}
			closed <- conn.Close(websocket.StatusNormalClosure, "")
		}
	}

	refreshed := httptest.NewTLSServer(serveHMR(&refreshedConnections, refreshedIDs, emptySnapshot, update))
	t.Cleanup(refreshed.Close)
	serveInitial := serveHMR(&initialConnections, initialIDs, snapshot)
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
	for event, err := range c.StreamHMR(ctx, names, ServerStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Snapshot != nil && event.Gap == nil && event.Update == nil:
			if len(event.Snapshot.Periods) == 0 {
				got = append(got, "empty snapshot")
			} else {
				got = append(got, "snapshot")
			}
		case event.Gap != nil && event.Snapshot == nil && event.Update == nil:
			got = append(got, "gap")
		case event.Update != nil && event.Snapshot == nil && event.Gap == nil:
			got = append(got, "update")
		default:
			t.Fatal("expected exactly one HMR event variant")
		}
		if len(got) == 1 {
			if got[0] != "snapshot" {
				t.Fatalf("first event = %q, want snapshot", got[0])
			}
			if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
				t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
			}
			close(refreshedDiscovery)
		}
	}
	want := []string{"snapshot", "gap", "empty snapshot", "update"}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %q, want %q", got, want)
	}
	if err := awaitError(t, closed); err != nil {
		t.Errorf("normal WebSocket close: %v", err)
	}
	if <-initialIDs == <-refreshedIDs {
		t.Error("expected a fresh HMR subscription ID on the refreshed host")
	}
	if first, second := initialConnections.Load(), refreshedConnections.Load(); first != 1 || second != 1 {
		t.Errorf("connections = (%d, %d), want (1, 1)", first, second)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery requests = %d, want 2", calls)
	}
}

func TestServerStreamCleanup(t *testing.T) {
	for _, kind := range []string{"account_state", "instruments", "hmr"} {
		for _, mode := range []string{"cancel", "close-paused", "break"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				names := []string{"EURUSD"}
				if kind == "account_state" {
					names = nil
				}
				closed := make(chan struct{})
				c := subscriptionTestClient(t, "events", kind, names, func(ctx context.Context, conn *websocket.Conn, _ string) {
					_ = conn.Write(ctx, websocket.MessageText, readFixture(t, serverFixture(kind)))
					<-conn.CloseRead(ctx).Done()
					close(closed)
				})
				ctx, cancel := context.WithCancel(tickContext(t))
				defer cancel()
				failures := 0
				for _, err := range testServerStream(c, ctx, kind, append([]string(nil), names...), ServerStreamOptions{}) {
					if err != nil {
						if !errors.Is(err, context.Canceled) {
							t.Fatal(err)
						}
						failures++
						continue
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
}

func TestServerInvalidSubscriptionBeforeNetwork(t *testing.T) {
	c := makeClient(t, func(*http.Request) (*http.Response, error) {
		t.Error("invalid subscription made request")
		return nil, errors.New("unexpected request")
	})
	for _, names := range [][]string{nil, {""}, {"EURUSD", "EURUSD"}, {"all", "EURUSD"}, {"bad/name"}} {
		for _, kind := range []string{"instruments", "hmr"} {
			failures := 0
			// Avoid the mutation in testServerStream for empty invalid inputs.
			if kind == "instruments" {
				for _, err := range c.StreamInstruments(tickContext(t), names, ServerStreamOptions{}) {
					if err == nil {
						t.Fatal("invalid input accepted")
					}
					failures++
				}
			} else {
				for _, err := range c.StreamHMR(tickContext(t), names, ServerStreamOptions{}) {
					if err == nil {
						t.Fatal("invalid input accepted")
					}
					failures++
				}
			}
			if failures != 1 {
				t.Fatal("expected one input failure")
			}
		}
	}
	for _, err := range c.StreamHMR(tickContext(t), []string{"all"}, ServerStreamOptions{}) {
		if err == nil {
			t.Fatal("HMR wildcard accepted")
		}
	}
}

func TestServerEventValidation(t *testing.T) {
	type decodeFunc func([]byte) (any, error)
	factory := func(kind string) decodeFunc {
		switch kind {
		case "account_state":
			decode := accountStateDecoder("synthetic-events-1")
			return func(data []byte) (any, error) { return decode(data) }
		case "instruments":
			decode := instrumentDecoder([]string{"EURUSD"}, "synthetic-events-1")
			return func(data []byte) (any, error) { return decode(data) }
		default:
			decode := hmrDecoder("synthetic-events-1")
			return func(data []byte) (any, error) { return decode(data) }
		}
	}
	protocolFailure := func(decode decodeFunc, data []byte) {
		t.Helper()
		_, err := decode(data)
		var protocol *ProtocolError
		if !errors.As(err, &protocol) {
			t.Fatalf("expected protocol error, got %v", err)
		}
	}
	for _, kind := range []string{"account_state", "instruments", "hmr"} {
		decode := factory(kind)
		for _, data := range []string{`bad JSON`, `[]`, `null`, `{}`, `{"event_type":null}`, `{"event_type":123}`, `{"event_type":"unexpected"}`, `{"id":"synthetic-events-1","code":3000}`} {
			protocolFailure(decode, []byte(data))
		}
		for _, id := range []string{"synthetic-events-1", "other"} {
			data, _ := json.Marshal(map[string]any{"id": id, "code": 3000, "error_message": "private details"})
			_, err := decode(data)
			if err == nil || strings.Contains(err.Error(), "private details") {
				t.Fatal("missing or unsafe subscription error")
			}
			var api *WebSocketAPIError
			var protocol *ProtocolError
			if id == "other" && !errors.As(err, &protocol) || id != "other" && !errors.As(err, &api) {
				t.Fatal("incorrect error correlation")
			}
		}
	}
	for _, row := range []struct {
		kind, fixture string
		fields        []string
	}{
		{"account_state", "account_state_event", []string{"event_time", "payload"}},
		{"instruments", "instrument_new", []string{"event_time", "payload", "action"}},
		{"hmr", "hmr_snapshot", []string{"periods"}},
		{"hmr", "hmr_update", []string{"upserted_periods", "removed_period_ids"}},
	} {
		for _, field := range row.fields {
			for _, omit := range []bool{true, false} {
				var value map[string]any
				_ = json.Unmarshal(readFixture(t, row.fixture), &value)
				if omit {
					delete(value, field)
				} else {
					value[field] = nil
				}
				data, _ := json.Marshal(value)
				protocolFailure(factory(row.kind), data)
			}
		}
	}
	for _, field := range []string{"period_id", "event_type", "instruments", "leverage", "start_time", "end_time"} {
		for _, omit := range []bool{true, false} {
			var value map[string]any
			_ = json.Unmarshal(readFixture(t, "hmr_snapshot"), &value)
			period := value["periods"].([]any)[0].(map[string]any)
			if omit {
				delete(period, field)
			} else {
				period[field] = nil
			}
			data, _ := json.Marshal(value)
			protocolFailure(factory("hmr"), data)
		}
	}
	for _, row := range []struct {
		field string
		value any
	}{
		{"period_id", "bad"}, {"event_type", "unknown"}, {"instruments", []string{}},
		{"instruments", []string{"bad/name"}}, {"leverage", 10},
	} {
		var value map[string]any
		_ = json.Unmarshal(readFixture(t, "hmr_snapshot"), &value)
		value["periods"].([]any)[0].(map[string]any)[row.field] = row.value
		data, _ := json.Marshal(value)
		protocolFailure(factory("hmr"), data)
	}
	hmr := factory("hmr")
	protocolFailure(hmr, readFixture(t, "hmr_update"))
	if _, err := hmr(readFixture(t, "hmr_empty_snapshot")); err != nil {
		t.Fatal(err)
	}
	if _, err := hmr(readFixture(t, "hmr_update")); err != nil {
		t.Fatal(err)
	}
	protocolFailure(hmr, []byte(`{"event_type":"hmr_update","upserted_periods":[],"removed_period_ids":["bad"]}`))
	if _, err := instrumentDecoder([]string{"all"}, "id")(readFixture(t, "instrument_new")); err != nil {
		t.Fatal(err)
	}
	if _, err := instrumentDecoder([]string{"XAUUSD"}, "id")(readFixture(t, "instrument_new")); err == nil {
		t.Fatal("unsubscribed instrument accepted")
	}
}

func TestServerProtocolFailureIsTerminal(t *testing.T) {
	for _, kind := range []string{"account_state", "instruments", "hmr"} {
		t.Run(kind, func(t *testing.T) {
			names := []string{"EURUSD"}
			if kind == "account_state" {
				names = nil
			}
			var calls atomic.Int32
			c := subscriptionTestClient(t, "events", kind, names, func(ctx context.Context, conn *websocket.Conn, _ string) {
				calls.Add(1)
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"event_type":"unexpected"}`))
				<-conn.CloseRead(ctx).Done()
			})
			failures := 0
			for _, err := range testServerStream(c, tickContext(t), kind, append([]string(nil), names...), ServerStreamOptions{MaxReconnects: 2}) {
				var protocol *ProtocolError
				if !errors.As(err, &protocol) {
					t.Fatal(err)
				}
				failures++
			}
			if calls.Load() != 1 || failures != 1 {
				t.Fatal("protocol error retried or lost")
			}
		})
	}
}

func TestAccountStateStreamUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx := tickContext(t)
	fixture := readFixture(t, "account_state_event")
	var discoveryCalls, staleRequests, refreshedConnections atomic.Int32
	closed := make(chan error, 1)
	refreshed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refreshedConnections.Add(1)
		if r.URL.Path != "/v1/server-events/accounts/123456/ws/events" {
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
		messageType, data, err := conn.Read(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		var payload struct {
			ID        string `json:"id"`
			Subscribe struct {
				Event string `json:"event"`
			} `json:"subscribe"`
		}
		if messageType != websocket.MessageText || json.Unmarshal(data, &payload) != nil ||
			payload.ID == "" || payload.Subscribe.Event != "account_state" {
			t.Error("invalid account state subscription")
			return
		}
		if err := conn.Write(ctx, websocket.MessageText, fixture); err != nil {
			t.Error(err)
			return
		}
		closed <- conn.Close(websocket.StatusNormalClosure, "")
	}))
	defer refreshed.Close()

	initial := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/trading/access-point" {
			staleRequests.Add(1)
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

	count := 0
	for event, err := range c.StreamAccountState(ctx, ServerStreamOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		if event.Gap != nil || event.AccountState == nil ||
			event.AccountState.Payload.AccountState.Balance.String() != "12345678901234567890.123456789" {
			t.Fatal("expected the account state event from the refreshed host")
		}
		count++
	}
	if count != 1 {
		t.Errorf("received %d events, want 1", count)
	}
	if calls := refreshedConnections.Load(); calls != 1 {
		t.Errorf("refreshed host received %d requests, want 1", calls)
	}
	if calls := staleRequests.Load(); calls != 0 {
		t.Errorf("initial host received %d non-discovery requests, want 0", calls)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", calls)
	}
	if err := awaitError(t, closed); err != nil {
		t.Errorf("normal WebSocket close: %v", err)
	}
}

func TestInstrumentReconnectUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx := tickContext(t)
	names := []string{"EURUSD", "XAUUSD"}
	var discoveryCalls, initialRequests, refreshedRequests atomic.Int32
	initialIDs, refreshedIDs := make(chan string, 1), make(chan string, 1)
	closed := make(chan error, 1)

	serveInstrument := func(requests *atomic.Int32, ids chan<- string, frame []byte, normalClose bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) != 1 || r.URL.Path != "/v1/server-events/accounts/123456/ws/events" {
				t.Errorf("unexpected stream request: %q", r.URL.Path)
				http.NotFound(w, r)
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
					Event       string   `json:"event"`
					Instruments []string `json:"instruments"`
				} `json:"subscribe"`
			}
			if messageType != websocket.MessageText || json.Unmarshal(data, &payload) != nil ||
				payload.ID == "" || payload.Subscribe.Event != "instruments" || !slices.Equal(payload.Subscribe.Instruments, names) {
				t.Error("invalid instruments subscription")
				return
			}
			ids <- payload.ID
			if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
				t.Errorf("write instrument event: %v", err)
				return
			}
			if normalClose {
				closed <- conn.Close(websocket.StatusNormalClosure, "")
			}
		}
	}

	refreshed := httptest.NewTLSServer(serveInstrument(&refreshedRequests, refreshedIDs, readFixture(t, "instrument_del"), true))
	t.Cleanup(refreshed.Close)
	serveInitial := serveInstrument(&initialRequests, initialIDs, readFixture(t, "instrument_new"), false)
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
	for event, err := range c.StreamInstruments(ctx, slices.Clone(names), ServerStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.Instrument != nil && event.Gap == nil:
			got = append(got, event.Instrument.Action)
		case event.Gap != nil && event.Instrument == nil:
			if event.Gap.ReconnectAttempt != 1 {
				t.Fatalf("unexpected reconnect attempt: %d", event.Gap.ReconnectAttempt)
			}
			got = append(got, "gap")
			if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
				t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
			}
		default:
			t.Fatal("expected exactly one instrument event variant")
		}
	}
	want := []string{"new", "gap", "del"}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %q, want %q", got, want)
	}
	if first, second := initialRequests.Load(), refreshedRequests.Load(); first != 1 || second != 1 {
		t.Errorf("stream requests = (%d, %d), want (1, 1)", first, second)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery requests = %d, want 2", calls)
	}
	if len(initialIDs) != 1 || len(refreshedIDs) != 1 {
		t.Fatal("expected an instruments subscription on each server")
	}
	if <-initialIDs == <-refreshedIDs {
		t.Error("expected a fresh instruments subscription ID on the refreshed host")
	}
	if err := awaitError(t, closed); err != nil {
		t.Errorf("normal WebSocket close: %v", err)
	}
}

func TestAccountStateReconnectUsesRefreshedDiscoveryHost(t *testing.T) {
	ctx := tickContext(t)
	initialFrame := readFixture(t, "account_state_event")
	refreshedFrame := []byte(strings.Replace(string(initialFrame), `"equity": "100.00"`, `"equity": "101.00"`, 1))
	var discoveryCalls, initialRequests, refreshedRequests atomic.Int32
	initialIDs, refreshedIDs := make(chan string, 1), make(chan string, 1)

	serveAccountState := func(requests *atomic.Int32, ids chan<- string, frame []byte, code websocket.StatusCode) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) != 1 || r.URL.Path != "/v1/server-events/accounts/123456/ws/events" {
				t.Errorf("unexpected stream request: %q", r.URL.Path)
				http.NotFound(w, r)
				return
			}
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.CloseNow()
			messageType, data, err := conn.Read(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			var payload struct {
				ID        string `json:"id"`
				Subscribe struct {
					Event string `json:"event"`
				} `json:"subscribe"`
			}
			if messageType != websocket.MessageText || json.Unmarshal(data, &payload) != nil ||
				payload.ID == "" || payload.Subscribe.Event != "account_state" {
				t.Error("invalid account state subscription")
				return
			}
			ids <- payload.ID
			if err := conn.Write(ctx, websocket.MessageText, frame); err != nil {
				t.Errorf("write account state event: %v", err)
				return
			}
			_ = conn.Close(code, "")
		}
	}

	refreshed := httptest.NewTLSServer(serveAccountState(&refreshedRequests, refreshedIDs, refreshedFrame, websocket.StatusNormalClosure))
	t.Cleanup(refreshed.Close)
	serveInitial := serveAccountState(&initialRequests, initialIDs, initialFrame, websocket.StatusServiceRestart)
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
	for event, err := range c.StreamAccountState(ctx, ServerStreamOptions{MaxReconnects: 1, ReconnectDelay: time.Millisecond}) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case event.AccountState != nil && event.Gap == nil:
			got = append(got, event.AccountState.Payload.AccountState.Equity.String())
		case event.Gap != nil && event.AccountState == nil:
			if event.Gap.ReconnectAttempt != 1 || event.Gap.CloseCode == nil ||
				*event.Gap.CloseCode != int(websocket.StatusServiceRestart) {
				t.Fatalf("unexpected gap: %+v", event.Gap)
			}
			got = append(got, "gap")
			if host, err := c.Discover(ctx, true); err != nil || host != refreshed.URL {
				t.Fatalf("refreshed Discover = %q, %v; want %q and no error", host, err, refreshed.URL)
			}
		default:
			t.Fatal("expected exactly one account state event variant")
		}
	}
	if want := []string{"100.00", "gap", "101.00"}; !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if first, second := initialRequests.Load(), refreshedRequests.Load(); first != 1 || second != 1 {
		t.Errorf("stream requests = (%d, %d), want (1, 1)", first, second)
	}
	if calls := discoveryCalls.Load(); calls != 2 {
		t.Errorf("discovery requests = %d, want 2", calls)
	}
	if len(initialIDs) != 1 || len(refreshedIDs) != 1 {
		t.Fatal("expected an account state subscription on each server")
	}
	if <-initialIDs == <-refreshedIDs {
		t.Error("expected a fresh account state subscription ID on the refreshed host")
	}
}
