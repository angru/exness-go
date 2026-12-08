package exness

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func discoveryResponse() *http.Response {
	return response(200, `{"access_point":"https://account.example","account_id":"123456"}`)
}

func makeClient(t *testing.T, handler roundTripFunc) *Client {
	t.Helper()
	c, err := NewClient(Config{Credentials: testCredentials(t), AccountID: "123456", DiscoveryURL: "https://gateway.example", Transport: handler})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func verifyRequest(t *testing.T, r *http.Request) {
	t.Helper()
	data, err := base64.RawURLEncoding.DecodeString(r.Header.Get("EXN-DATA"))
	if err != nil {
		t.Fatal(err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(r.Header.Get("EXN-SIGN"))
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := hex.DecodeString(testPublic)
	if !ed25519.Verify(pub, data, sig) {
		t.Fatal("invalid request signature")
	}
	var payload signedPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Path != r.URL.RequestURI() || payload.Method != "GET" || r.Body != nil || payload.BodyHash != "47DEQpj8HBSa-_TImW-5JCeuQeRkm5NMpJWZG3hSuFU" {
		t.Fatal("signature does not match sent request")
	}
}

func TestReadWorkflowsAndCachedDiscovery(t *testing.T) {
	var paths []string
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		verifyRequest(t, r)
		paths = append(paths, r.URL.Path)
		if r.URL.Host == "gateway.example" {
			if r.URL.Query().Get("account_id") != "123456" {
				t.Fatal("wrong discovery account")
			}
			return discoveryResponse(), nil
		}
		if r.URL.Host != "account.example" {
			t.Fatal("wrong host")
		}
		name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		return response(200, string(readFixture(t, name))), nil
	})
	ctx := context.Background()
	account, err := c.GetAccount(ctx)
	if err != nil || account.AccountID != "123456" {
		t.Fatalf("account: %v", err)
	}
	instruments, err := c.GetInstruments(ctx)
	if err != nil || len(instruments.Instruments) != 2 {
		t.Fatalf("instruments: %v", err)
	}
	snapshot, err := c.GetSnapshot(ctx)
	if err != nil || snapshot.AccountState.Balance.String() != "12345678901234567890.123456789" {
		t.Fatalf("snapshot: %v", err)
	}
	limits, err := c.GetLimits(ctx)
	if err != nil || *limits.Limits.Rest.Methods[0].Limits.HistoryRangeDays != 7 {
		t.Fatalf("limits: %v", err)
	}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	orders, err := c.GetOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
	if err != nil || orders.Items[0].Order.OrderID != "1002" {
		t.Fatalf("orders: %v", err)
	}
	deals, err := c.GetDealsHistory(ctx, DealHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
	if err != nil || deals.Items[0].Deal.Profit.Amount.String() != "100.01" {
		t.Fatalf("deals: %v", err)
	}
	want := []string{"/v1/trading/access-point", "/v1/configuration/accounts/123456/account", "/v1/configuration/accounts/123456/instruments", "/v1/trading/accounts/123456/snapshot", "/v1/configuration/accounts/123456/limits", "/v1/history/accounts/123456/orders", "/v1/history/accounts/123456/deals"}
	if !reflect.DeepEqual(paths, want) {
		t.Fatalf("paths: %v", paths)
	}
}

func TestGetAccountResponseSizeLimit(t *testing.T) {
	const limit = 16 << 20
	accountJSON := string(readFixture(t, "account"))
	padded := accountJSON + strings.Repeat(" ", limit+1-len(accountJSON))
	for _, tc := range []struct {
		name string
		size int
	}{
		{"at_limit", limit},
		{"one_byte_over", limit + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				switch r.URL.Host + r.URL.Path {
				case "gateway.example/v1/trading/access-point":
					return discoveryResponse(), nil
				case "account.example/v1/configuration/accounts/123456/account":
					return response(http.StatusOK, padded[:tc.size]), nil
				default:
					t.Fatal("unexpected request")
					return nil, nil
				}
			})

			account, err := c.GetAccount(context.Background())
			if tc.size > limit {
				var protocolErr *ProtocolError
				if !errors.As(err, &protocolErr) || protocolErr.Message != "API response exceeds 16 MiB" {
					t.Fatalf("GetAccount error = %v, want ProtocolError for an oversized response", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if account == nil || account.AccountID != "123456" {
				t.Fatal("GetAccount did not decode the expected account")
			}
		})
	}
}

func TestPaginationBothResources(t *testing.T) {
	for _, kind := range []string{"orders", "deals"} {
		t.Run(kind, func(t *testing.T) {
			calls := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				verifyRequest(t, r)
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				calls++
				if calls == 1 {
					return response(200, string(readFixture(t, kind))), nil
				}
				want := "next-page"
				if kind == "orders" {
					want = "opaque+/= &%?Ж"
				}
				if r.URL.Query().Get("cursor") != want || len(r.URL.Query()) != 2 {
					t.Fatal("cursor changed or filters carried forward")
				}
				return response(200, `{"items":[],"has_more":false}`), nil
			})
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			query := HistoryQuery{From: &start, Instrument: "EURUSD", Limit: 20}
			count := 0
			if kind == "orders" {
				for _, err := range c.IterOrdersHistory(context.Background(), OrderHistoryQuery{query, OrderFilled}) {
					if err != nil {
						t.Fatal(err)
					}
					count++
				}
			} else {
				for _, err := range c.IterDealsHistory(context.Background(), DealHistoryQuery{query, DealBalance}) {
					if err != nil {
						t.Fatal(err)
					}
					count++
				}
			}
			if calls != 2 || count != 1 {
				t.Fatalf("calls=%d rows=%d", calls, count)
			}
		})
	}
}

func TestPaginationContinuesAfterEmptyPage(t *testing.T) {
	const cursor = "opaque+/= &%?Ж"
	for _, tt := range []struct {
		kind string
		id   string
	}{
		{"orders", "1002"},
		{"deals", "3001"},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			var fixture struct {
				Items json.RawMessage `json:"items"`
			}
			if err := json.Unmarshal(readFixture(t, tt.kind), &fixture); err != nil {
				t.Fatal(err)
			}
			historyCalls := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				switch r.URL.Host + r.URL.Path {
				case "gateway.example/v1/trading/access-point":
					return discoveryResponse(), nil
				case "account.example/v1/history/accounts/123456/" + tt.kind:
					historyCalls++
					switch historyCalls {
					case 1:
						return response(http.StatusOK, `{"items":[],"has_more":true,"next_cursor":"`+cursor+`"}`), nil
					case 2:
						want := url.Values{"cursor": {cursor}, "limit": {"20"}}
						if got := r.URL.Query(); !reflect.DeepEqual(got, want) {
							t.Fatalf("second request query = %v, want %v", got, want)
						}
						return response(http.StatusOK, `{"items":`+string(fixture.Items)+`,"has_more":false}`), nil
					}
				}
				t.Fatal("unexpected request")
				return nil, nil
			})

			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			end := start.AddDate(0, 0, 2)
			query := HistoryQuery{From: &start, To: &end, Instrument: "EURUSD", Limit: 20}
			var ids []string
			if tt.kind == "orders" {
				for item, err := range c.IterOrdersHistory(t.Context(), OrderHistoryQuery{query, OrderFilled}) {
					if err != nil {
						t.Fatal(err)
					}
					ids = append(ids, item.Order.OrderID)
				}
			} else {
				for item, err := range c.IterDealsHistory(t.Context(), DealHistoryQuery{query, DealBalance}) {
					if err != nil {
						t.Fatal(err)
					}
					ids = append(ids, item.Deal.DealID)
				}
			}
			if want := []string{tt.id}; !reflect.DeepEqual(ids, want) {
				t.Fatalf("result IDs = %v, want %v", ids, want)
			}
			if historyCalls != 2 {
				t.Fatalf("history requests = %d, want 2", historyCalls)
			}
		})
	}
}

func TestPaginationUsesRefreshedDiscoveryHost(t *testing.T) {
	const cursor = "opaque+/= &%?Ж"
	const refreshedHost = "account-refreshed.example"
	const secondID = "4001"
	for _, tt := range []struct {
		kind, firstID, fixtureCursor, filter, value string
	}{
		{"orders", "1002", cursor, "order_state", string(OrderFilled)},
		{"deals", "3001", "next-page", "deal_type", string(DealBalance)},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			fixture := string(readFixture(t, tt.kind))
			firstPage := strings.Replace(fixture, `"`+tt.fixtureCursor+`"`, `"`+cursor+`"`, 1)
			secondPage := strings.NewReplacer(
				`"has_more": true`, `"has_more": false`,
				`"next_cursor": "`+tt.fixtureCursor+`"`, `"next_cursor": null`,
				`"`+tt.firstID+`"`, `"`+secondID+`"`,
			).Replace(fixture)
			ctx := t.Context()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			end := start.AddDate(0, 0, 2)
			query := HistoryQuery{From: &start, To: &end, Instrument: "EURUSD", Limit: 20}
			discoveryPath := "gateway.example/v1/trading/access-point"
			discoveryQuery := url.Values{"account_id": {"123456"}}
			historyPath := "/v1/history/accounts/123456/" + tt.kind
			requests := []struct {
				target string
				query  url.Values
				reply  *http.Response
			}{
				{discoveryPath, discoveryQuery, discoveryResponse()},
				{"account.example" + historyPath, url.Values{
					"from": {start.Format(time.RFC3339)}, "to": {end.Format(time.RFC3339)},
					"instrument": {"EURUSD"}, "limit": {"20"}, tt.filter: {tt.value},
				}, response(http.StatusOK, firstPage)},
				{discoveryPath, discoveryQuery, response(http.StatusOK, `{"access_point":"https://`+refreshedHost+`","account_id":"123456"}`)},
				{refreshedHost + historyPath, url.Values{"cursor": {cursor}, "limit": {"20"}}, response(http.StatusOK, secondPage)},
			}
			calls := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				if calls >= len(requests) {
					t.Fatal("unexpected extra request")
				}
				want := requests[calls]
				calls++
				if target := r.URL.Host + r.URL.Path; r.URL.Scheme != "https" || target != want.target {
					t.Fatalf("request %d = %s://%s, want https://%s", calls, r.URL.Scheme, target, want.target)
				}
				if got := r.URL.Query(); !reflect.DeepEqual(got, want.query) {
					t.Fatalf("request %d query = %v, want %v", calls, got, want.query)
				}
				return want.reply, nil
			})

			var ids []string
			yielded := func(id string) {
				ids = append(ids, id)
				if len(ids) == 1 {
					if host, err := c.Discover(ctx, true); err != nil || host != "https://"+refreshedHost {
						t.Fatalf("refresh = %q, %v; want https://%s and no error", host, err, refreshedHost)
					}
				}
			}
			if tt.kind == "orders" {
				for item, err := range c.IterOrdersHistory(ctx, OrderHistoryQuery{query, OrderFilled}) {
					if err != nil {
						t.Fatal(err)
					}
					yielded(item.Order.OrderID)
				}
			} else {
				for item, err := range c.IterDealsHistory(ctx, DealHistoryQuery{query, DealBalance}) {
					if err != nil {
						t.Fatal(err)
					}
					yielded(item.Deal.DealID)
				}
			}
			if want := []string{tt.firstID, secondID}; !reflect.DeepEqual(ids, want) {
				t.Errorf("result IDs = %v, want %v", ids, want)
			}
			if calls != len(requests) {
				t.Errorf("requests = %d, want %d", calls, len(requests))
			}
		})
	}
}

func TestPaginationRejectsInconsistentSecondPage(t *testing.T) {
	for _, tt := range []struct {
		kind       string
		firstID    string
		nextCursor string
	}{
		{"orders", "1002", "opaque+/= &%?Ж"},
		{"deals", "3001", "next-page"},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			firstPage := string(readFixture(t, tt.kind))
			secondPage := strings.NewReplacer(
				`"has_more": true`, `"has_more": false`,
				`"`+tt.nextCursor+`"`, `"unused-cursor"`,
				`"`+tt.firstID+`"`, `"4001"`,
			).Replace(firstPage)
			historyCalls := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				switch r.URL.Host + r.URL.Path {
				case "gateway.example/v1/trading/access-point":
					return discoveryResponse(), nil
				case "account.example/v1/history/accounts/123456/" + tt.kind:
					historyCalls++
					switch historyCalls {
					case 1:
						return response(http.StatusOK, firstPage), nil
					case 2:
						if got := r.URL.Query().Get("cursor"); got != tt.nextCursor {
							t.Fatalf("second request cursor = %q, want %q", got, tt.nextCursor)
						}
						return response(http.StatusOK, secondPage), nil
					}
				}
				t.Fatal("unexpected request")
				return nil, nil
			})

			results := 0
			check := func(id string, err error) {
				results++
				switch results {
				case 1:
					if id != tt.firstID || err != nil {
						t.Fatalf("first result = (%q, %v), want (%q, nil)", id, err, tt.firstID)
					}
				case 2:
					var protocol *ProtocolError
					if id != "" || !errors.As(err, &protocol) || protocol.Message != "Inconsistent or repeated history continuation cursor" {
						t.Fatalf("second result = (%q, %v), want only a cursor ProtocolError", id, err)
					}
				default:
					t.Fatalf("unexpected result (%q, %v)", id, err)
				}
			}
			ctx := t.Context()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			query := HistoryQuery{From: &start}
			if tt.kind == "orders" {
				for item, err := range c.IterOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: query}) {
					check(item.Order.OrderID, err)
				}
			} else {
				for item, err := range c.IterDealsHistory(ctx, DealHistoryQuery{HistoryQuery: query}) {
					check(item.Deal.DealID, err)
				}
			}
			if results != 2 || historyCalls != 2 {
				t.Fatalf("results=%d history requests=%d, want two of each", results, historyCalls)
			}
		})
	}
}

func TestPaginationStopsAfterBreak(t *testing.T) {
	for _, kind := range []string{"orders", "deals"} {
		t.Run(kind, func(t *testing.T) {
			historyCalls := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				if r.URL.Path != "/v1/history/accounts/123456/"+kind {
					t.Fatalf("unexpected request path: %s", r.URL.Path)
				}
				historyCalls++
				if historyCalls == 1 {
					return response(200, string(readFixture(t, kind))), nil
				}
				return response(200, `{"items":[],"has_more":false}`), nil
			})

			ctx := t.Context()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			query := HistoryQuery{From: &start}
			rows := 0
			if kind == "orders" {
				for _, err := range c.IterOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: query}) {
					if err != nil {
						t.Fatal(err)
					}
					rows++
					break
				}
			} else {
				for _, err := range c.IterDealsHistory(ctx, DealHistoryQuery{HistoryQuery: query}) {
					if err != nil {
						t.Fatal(err)
					}
					rows++
					break
				}
			}
			if rows != 1 || historyCalls != 1 {
				t.Fatalf("rows=%d history requests=%d, want one of each", rows, historyCalls)
			}
		})
	}
}

func TestPaginationResumesFromCursor(t *testing.T) {
	for _, tt := range []struct {
		kind       string
		nextCursor string
	}{
		{"orders", "opaque+/= &%?Ж"},
		{"deals", "next-page"},
	} {
		for _, scenario := range []struct {
			name, cursor, nextCursor        string
			wantCalls, wantRows, wantErrors int
		}{
			{"new", "saved-page", tt.nextCursor, 2, 1, 0},
			{"repeated", tt.nextCursor, tt.nextCursor, 1, 0, 1},
			{"cycle", "saved+/= &%?Я", "next+/= &%?Ж", 2, 1, 1},
		} {
			t.Run(tt.kind+"/"+scenario.name, func(t *testing.T) {
				page := string(readFixture(t, tt.kind))
				fixtureCursor := `"` + tt.nextCursor + `"`
				cursor := scenario.cursor
				calls := 0
				c := makeClient(t, func(r *http.Request) (*http.Response, error) {
					if r.URL.Host == "gateway.example" {
						return discoveryResponse(), nil
					}
					calls++
					if calls > scenario.wantCalls {
						t.Fatal("unexpected history request")
					}
					wantCursor := cursor
					if calls == 2 {
						wantCursor = scenario.nextCursor
					}
					params := r.URL.Query()
					if params.Get("cursor") != wantCursor || params.Get("limit") != "20" || len(params) != 2 {
						t.Fatalf("unexpected history query: %v", params)
					}
					if calls == 1 {
						return response(200, strings.Replace(page, fixtureCursor, `"`+scenario.nextCursor+`"`, 1)), nil
					}
					if scenario.name == "cycle" {
						return response(200, strings.Replace(page, fixtureCursor, `"`+cursor+`"`, 1)), nil
					}
					return response(200, `{"items":[],"has_more":false}`), nil
				})
				ctx := context.Background()
				query := HistoryQuery{Cursor: &cursor, Limit: 20}
				rows, failures := 0, 0
				record := func(eventTime time.Time, err error) {
					if err == nil {
						if calls != 1 || failures != 0 {
							t.Fatal("expected rows only from the first page before any error")
						}
						rows++
						return
					}
					var protocol *ProtocolError
					if !errors.As(err, &protocol) {
						t.Fatalf("expected protocol error, got %v", err)
					}
					if !eventTime.IsZero() {
						t.Fatal("unexpected history row alongside protocol error")
					}
					if calls != scenario.wantCalls || rows != scenario.wantRows {
						t.Fatalf("protocol error after %d requests and %d rows", calls, rows)
					}
					failures++
				}
				if tt.kind == "orders" {
					for item, err := range c.IterOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: query}) {
						record(item.EventTime, err)
					}
				} else {
					for item, err := range c.IterDealsHistory(ctx, DealHistoryQuery{HistoryQuery: query}) {
						record(item.EventTime, err)
					}
				}
				if calls != scenario.wantCalls || rows != scenario.wantRows || failures != scenario.wantErrors {
					t.Fatalf("calls=%d rows=%d errors=%d, want %d/%d/%d", calls, rows, failures, scenario.wantCalls, scenario.wantRows, scenario.wantErrors)
				}
			})
		}
	}
}

func TestHTTPFailuresNoRedirectOrRetry(t *testing.T) {
	for _, status := range []int{302, 401, 403, 429, 503} {
		calls := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			calls++
			rsp := response(status, `{"code":1001,"error_message":"AUTH_INVALID_SIGNATURE"}`)
			rsp.Header.Set("Location", "https://elsewhere.example")
			rsp.Header.Set("Retry-After", "60")
			return rsp, nil
		})
		_, err := c.GetAccount(context.Background())
		var api *APIError
		if !errors.As(err, &api) || api.StatusCode != status || *api.Code != 1001 || api.RetryAfter != "60" || calls != 1 {
			t.Fatalf("HTTP %d: %v; calls=%d", status, err, calls)
		}
		if strings.Contains(api.Error(), "AUTH_INVALID") {
			t.Fatal("untrusted text leaked into error formatting")
		}
	}
}

func TestMalformedResponsesAndDiscovery(t *testing.T) {
	for _, body := range []string{"", "   ", "not json", "[]", "null", "{}", `{"access_point":123}`, `{"access_point":"http://insecure.example"}`, `{"access_point":"https://ap.example","account_id":"99"}`} {
		c := makeClient(t, func(r *http.Request) (*http.Response, error) { return response(200, body), nil })
		_, err := c.GetAccount(context.Background())
		var protocol *ProtocolError
		if !errors.As(err, &protocol) {
			t.Fatalf("expected protocol error for %q: %v", body, err)
		}
	}
	c := makeClient(t, func(r *http.Request) (*http.Response, error) { return response(502, "private body"), nil })
	_, err := c.GetAccount(context.Background())
	var api *APIError
	if !errors.As(err, &api) || api.Code != nil || strings.Contains(err.Error(), "private body") {
		t.Fatal(err)
	}
}

func TestCancellationRefreshAndClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := makeClient(t, func(r *http.Request) (*http.Response, error) { return nil, r.Context().Err() })
	_, err := c.GetAccount(ctx)
	var transport *TransportError
	if !errors.As(err, &transport) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	calls := 0
	c = makeClient(t, func(r *http.Request) (*http.Response, error) { calls++; return discoveryResponse(), nil })
	for _, refresh := range []bool{false, false, true} {
		if _, err := c.Discover(context.Background(), refresh); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Fatal("discovery cache failed")
	}
	c.Close()
	c.Close()
	if _, err := c.GetAccount(context.Background()); err == nil {
		t.Fatal("closed client accepted operation")
	}
}

func TestGetAccountUsesRefreshedDiscoveryHost(t *testing.T) {
	const refreshedHost = "account-refreshed.example"
	discoveryCalls := 0
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gateway.example" {
			discoveryCalls++
			if discoveryCalls == 1 {
				return discoveryResponse(), nil
			}
			return response(http.StatusOK, `{"access_point":"https://`+refreshedHost+`","account_id":"123456"}`), nil
		}
		if r.URL.Scheme != "https" || r.URL.Host != refreshedHost {
			t.Errorf("account request origin = %s://%s, want https://%s", r.URL.Scheme, r.URL.Host, refreshedHost)
		}
		if r.URL.Path != "/v1/configuration/accounts/123456/account" {
			t.Errorf("unexpected account request path: %q", r.URL.Path)
		}
		return response(http.StatusOK, string(readFixture(t, "account"))), nil
	})

	ctx := t.Context()
	if host, err := c.Discover(ctx, false); err != nil || host != "https://account.example" {
		t.Fatalf("initial Discover = %q, %v; want https://account.example and no error", host, err)
	}
	if host, err := c.Discover(ctx, true); err != nil || host != "https://"+refreshedHost {
		t.Fatalf("refreshed Discover = %q, %v; want https://%s and no error", host, err, refreshedHost)
	}

	account, err := c.GetAccount(ctx)
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if account == nil || account.AccountID != "123456" || account.AccountName == nil || *account.AccountName != "Synthetic account" {
		t.Fatal("GetAccount did not decode the expected account")
	}
	if discoveryCalls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", discoveryCalls)
	}
}

func TestDiscoveryCacheSurvivesFailedRefresh(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
	}{
		{"different account", `{"access_point":"https://other.example","account_id":"99"}`},
		{"invalid port", `{"access_point":"https://other.example:65536","account_id":"123456"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			testDiscoveryCacheSurvivesFailedRefresh(t, tt.body)
		})
	}
}

func testDiscoveryCacheSurvivesFailedRefresh(t *testing.T, refreshBody string) {
	t.Helper()
	const originalHost = "https://account.example"
	calls := 0
	c := makeClient(t, func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return discoveryResponse(), nil
		}
		return response(http.StatusOK, refreshBody), nil
	})

	ctx := t.Context()
	if host, err := c.Discover(ctx, false); err != nil || host != originalHost {
		t.Fatalf("initial Discover = %q, %v; want %q and no error", host, err, originalHost)
	}

	var protocol *ProtocolError
	if _, err := c.Discover(ctx, true); !errors.As(err, &protocol) {
		t.Fatalf("Discover refresh error = %v, want ProtocolError", err)
	}

	if host, err := c.Discover(ctx, false); err != nil || host != originalHost {
		t.Errorf("cached Discover = %q, %v; want %q and no error", host, err, originalHost)
	}
	if calls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", calls)
	}
}

func TestDiscoveryCacheSurvivesRateLimitedRefresh(t *testing.T) {
	const originalHost = "account.example"
	const retryAfter = "60"
	discoveryCalls := 0
	var accountHost string
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gateway.example" {
			discoveryCalls++
			if discoveryCalls == 1 {
				return discoveryResponse(), nil
			}
			rsp := response(http.StatusTooManyRequests, `{}`)
			rsp.Header.Set("Retry-After", retryAfter)
			return rsp, nil
		}
		accountHost = r.URL.Host
		return response(http.StatusOK, string(readFixture(t, "account"))), nil
	})

	ctx := t.Context()
	if host, err := c.Discover(ctx, false); err != nil || host != "https://"+originalHost {
		t.Fatalf("initial Discover = %q, %v; want https://%s and no error", host, err, originalHost)
	}

	_, err := c.Discover(ctx, true)
	var api *APIError
	if !errors.As(err, &api) {
		t.Fatalf("Discover refresh error = %v, want APIError", err)
	}
	if api.StatusCode != http.StatusTooManyRequests || api.RetryAfter != retryAfter {
		t.Fatalf("Discover refresh status = %d, Retry-After = %q; want 429 and %q", api.StatusCode, api.RetryAfter, retryAfter)
	}

	if _, err := c.GetAccount(ctx); err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if accountHost != originalHost {
		t.Errorf("account request host = %q, want %q", accountHost, originalHost)
	}
	if discoveryCalls != 2 {
		t.Errorf("discovery made %d HTTP requests, want 2", discoveryCalls)
	}
}

func TestConcurrentDiscoveryIsCached(t *testing.T) {
	var calls atomic.Int32
	c := makeClient(t, func(r *http.Request) (*http.Response, error) { calls.Add(1); return discoveryResponse(), nil })
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if _, err := c.Discover(context.Background(), false); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("discovery called %d times", calls.Load())
	}
}

func TestQueuedDiscoveryRecoversAfterFirstFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const wantHost = "https://account.example"
		firstFailure := errors.New("synthetic transport failure")
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var calls atomic.Int32
		c := makeClient(t, func(*http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
				return nil, firstFailure
			}
			return discoveryResponse(), nil
		})

		ctx := context.Background()
		firstDone := make(chan error, 1)
		go func() {
			_, err := c.Discover(ctx, false)
			firstDone <- err
		}()
		<-firstEntered

		type result struct {
			host string
			err  error
		}
		secondDone := make(chan result, 1)
		go func() {
			host, err := c.Discover(ctx, false)
			secondDone <- result{host: host, err: err}
		}()
		synctest.Wait()
		select {
		case <-secondDone:
			t.Error("second discovery completed while the first request was blocked")
		default:
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("HTTP requests while the first request was blocked = %d, want 1", got)
		}
		close(releaseFirst)
		if t.Failed() {
			return
		}

		if err := <-firstDone; !errors.Is(err, firstFailure) {
			t.Errorf("first discovery error = %v, want %v", err, firstFailure)
		}
		if got := <-secondDone; got.err != nil || got.host != wantHost {
			t.Errorf("second discovery = (%q, %v), want (%q, nil)", got.host, got.err, wantHost)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("HTTP requests after second discovery = %d, want 2", got)
		}
		if host, err := c.Discover(ctx, false); err != nil || host != wantHost {
			t.Errorf("third discovery = (%q, %v), want (%q, nil)", host, err, wantHost)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("total HTTP requests = %d, want 2", got)
		}
	})
}

func TestBaseURLPort(t *testing.T) {
	for _, tt := range []struct {
		url  string
		want string
	}{
		{"https://host:0", ""},
		{"https://host:65536", ""},
		{"https://host:", ""},
		{"https://host:1", "https://host:1"},
		{"https://host:65535", "https://host:65535"},
		{"https://[::1]:65535/", "https://[::1]:65535"},
		{"https://[::1]", "https://[::1]"},
	} {
		t.Run(tt.url, func(t *testing.T) {
			got, err := baseURL(tt.url)
			if got != tt.want || (err != nil) != (tt.want == "") {
				t.Errorf("baseURL(%q) = %q, %v; want origin %q (empty on error)", tt.url, got, err, tt.want)
			}
		})
	}
}

func TestConfigurationAndQueryValidation(t *testing.T) {
	for _, id := range []string{"", "0", "-1", "01", "1/2", "18446744073709551616"} {
		_, err := NewClient(Config{Credentials: testCredentials(t), AccountID: id, DiscoveryURL: "https://gateway.example"})
		if err == nil {
			t.Fatalf("invalid account accepted: %q", id)
		}
	}
	for _, host := range []string{"bad", "http://gateway.example", "https://u:p@host", "https://host/path", "https://host?", "https://host#", "https://host:bad", "https://host/%2f"} {
		if _, err := baseURL(host); err == nil {
			t.Fatalf("invalid host accepted: %q", host)
		}
	}
	if _, err := NewClient(Config{}); err == nil {
		t.Fatal("empty config accepted")
	}
	if _, err := NewClient(Config{Credentials: testCredentials(t), AccountID: "1", DiscoveryURL: "https://gateway.example", Timeout: -1}); err == nil {
		t.Fatal("negative timeout accepted")
	}
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		t.Fatal("invalid query made a network call")
		return nil, nil
	})
	start := time.Now()
	before := start.Add(-time.Hour)
	cursor := "opaque"
	empty := ""
	for _, query := range []HistoryQuery{
		{}, {From: &start, Limit: -1}, {From: &start, Limit: 201},
		{From: &start, To: &before}, {From: &start, Instrument: "invalid/name"},
		{From: &start, Cursor: &cursor}, {Cursor: &empty},
	} {
		if _, err := c.GetDealsHistory(context.Background(), DealHistoryQuery{HistoryQuery: query}); err == nil {
			t.Fatal("invalid history query accepted")
		}
	}
	if _, err := c.GetOrdersHistory(context.Background(), OrderHistoryQuery{OrderState: "bad"}); err == nil {
		t.Fatal("invalid order filter accepted")
	}
	if _, err := c.GetDealsHistory(context.Background(), DealHistoryQuery{DealType: "bad"}); err == nil {
		t.Fatal("invalid deal filter accepted")
	}
}
