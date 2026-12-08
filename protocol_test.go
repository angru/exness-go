package exness

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestRequiredResponseData(t *testing.T) {
	ctx := context.Background()
	start := time.Now().Add(-time.Hour)
	cases := []struct {
		name string
		body string
		call func(*Client) error
	}{
		{"account mismatch", `{"account_id":"99","create_date":"2026-01-01T00:00:00Z"}`, func(c *Client) error { _, err := c.GetAccount(ctx); return err }},
		{"account date", `{"account_id":"123456"}`, func(c *Client) error { _, err := c.GetAccount(ctx); return err }},
		{"instrument syntax", `{"instruments":["EUR/USD"]}`, func(c *Client) error { _, err := c.GetInstruments(ctx); return err }},
		{"missing balance", `{"account_state":{"equity":"0","used_margin":"0"}}`, func(c *Client) error { _, err := c.GetSnapshot(ctx); return err }},
		{"numeric balance", `{"account_state":{"balance":1.1,"equity":"0","used_margin":"0"}}`, func(c *Client) error { _, err := c.GetSnapshot(ctx); return err }},
		{"incomplete order", `{"account_state":{"balance":"0","equity":"0","used_margin":"0"},"orders":[{}]}`, func(c *Client) error { _, err := c.GetSnapshot(ctx); return err }},
		{"incomplete position", `{"account_state":{"balance":"0","equity":"0","used_margin":"0"},"positions":[{}]}`, func(c *Client) error { _, err := c.GetSnapshot(ctx); return err }},
		{"missing limits", `{}`, func(c *Client) error { _, err := c.GetLimits(ctx); return err }},
		{"missing orders", `{}`, func(c *Client) error {
			_, err := c.GetOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
			return err
		}},
		{"invalid orders", `{"items":[{}]}`, func(c *Client) error {
			_, err := c.GetOrdersHistory(ctx, OrderHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
			return err
		}},
		{"missing deals", `{}`, func(c *Client) error {
			_, err := c.GetDealsHistory(ctx, DealHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
			return err
		}},
		{"invalid deals", `{"items":[{}]}`, func(c *Client) error {
			_, err := c.GetDealsHistory(ctx, DealHistoryQuery{HistoryQuery: HistoryQuery{From: &start}})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				return response(200, tc.body), nil
			})
			var protocol *ProtocolError
			if err := tc.call(c); !errors.As(err, &protocol) {
				t.Fatalf("expected ProtocolError: %v", err)
			}
		})
	}
}

func TestIteratorReportsLaterFailure(t *testing.T) {
	calls := 0
	c := makeClient(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "gateway.example" {
			return discoveryResponse(), nil
		}
		calls++
		if calls == 1 {
			return response(200, string(readFixture(t, "deals"))), nil
		}
		if calls == 2 && r.URL.Query().Get("cursor") != "next-page" {
			t.Errorf("second request cursor = %q, want next-page", r.URL.Query().Get("cursor"))
		}
		return response(http.StatusServiceUnavailable, `{"code":2,"error_message":"SYSTEM_TEMPORARY_UNAVAILABLE"}`), nil
	})
	start := time.Now().Add(-time.Hour)
	rows, failures := 0, 0
	for item, err := range c.IterDealsHistory(context.Background(), DealHistoryQuery{HistoryQuery: HistoryQuery{From: &start}}) {
		if err != nil {
			if rows != 1 || failures != 0 || calls != 2 {
				t.Fatalf("unexpected error after %d rows, %d failures and %d requests: %v", rows, failures, calls, err)
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("expected *APIError, got %T: %v", err, err)
			}
			if apiErr.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("HTTP status = %d, want 503", apiErr.StatusCode)
			}
			if apiErr.Code == nil || *apiErr.Code != 2 {
				t.Errorf("expected API code 2: %v", apiErr)
			}
			if apiErr.ErrorMessage == nil || *apiErr.ErrorMessage != "SYSTEM_TEMPORARY_UNAVAILABLE" {
				t.Error("expected API message SYSTEM_TEMPORARY_UNAVAILABLE")
			}
			failures++
		} else {
			if rows != 0 || failures != 0 || calls != 1 || item.Deal.DealID != "3001" {
				t.Fatalf("unexpected deal %q after %d rows, %d failures and %d requests", item.Deal.DealID, rows, failures, calls)
			}
			rows++
		}
	}
	if rows != 1 || failures != 1 || calls != 2 {
		t.Fatalf("rows=%d failures=%d calls=%d", rows, failures, calls)
	}
}
