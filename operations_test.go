package exness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func ptr(value string) *string { return &value }

func TestSharedOperationCorrelation(t *testing.T) {
	// These fixtures contain identity fragments, not full server event envelopes.
	type correlationEvent TransactionEvent
	var cases []struct {
		Name      string `json:"name"`
		Reference struct {
			OperationID     string `json:"operation_id"`
			ClientRequestID string `json:"client_request_id"`
		} `json:"reference"`
		Candidate correlationEvent `json:"candidate"`
		Outcome   string           `json:"outcome"`
	}
	if err := json.Unmarshal(readFixture(t, "operation-correlation-cases"), &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			ref := OperationReference{tc.Reference.OperationID, tc.Reference.ClientRequestID}
			check := func(matched bool, err error) {
				t.Helper()
				var protocol *ProtocolError
				if tc.Outcome == "conflict" {
					if !errors.As(err, &protocol) {
						t.Fatalf("expected conflict: %v", err)
					}
				} else if err != nil || matched != (tc.Outcome == "match") {
					t.Fatalf("match=%v err=%v", matched, err)
				}
			}
			check(ref.MatchesEvent(TransactionEvent(tc.Candidate)))
			if tc.Candidate.Status != nil {
				t.Fatal("identity must not invent a terminal status")
			}
			if tc.Candidate.OperationID != nil {
				check(ref.MatchesStatus(OperationStatus{OperationID: *tc.Candidate.OperationID, ClientRequestID: tc.Candidate.ClientRequestID}))
			}
		})
	}
}

func TestOperationReferenceFromAck(t *testing.T) {
	var ack AckResponse
	if err := json.Unmarshal(readFixture(t, "ack_accepted"), &ack); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"", "trade-test-0001"} {
		ref, err := OperationReferenceFromAck(ack, key)
		if err != nil || ref.OperationID != "000789" || ref.ClientRequestID != "trade-test-0001" {
			t.Fatalf("bad identity: %v", err)
		}
		if strings.Contains(fmt.Sprintf("%v %#v", ref, ref), "trade-test") {
			t.Fatal("identity leaked")
		}
	}
	if _, err := OperationReferenceFromAck(ack, "other-key"); err == nil {
		t.Fatal("accepted conflicting echo")
	}
	for _, value := range []AckResponse{{}, {Status: "accepted"}, {Status: "accepted", OperationID: ptr("invalid")}, {Status: "accepted", OperationID: ptr("789"), ClientRequestID: ptr("")}} {
		if _, err := OperationReferenceFromAck(value, ""); err == nil {
			t.Fatal("accepted invalid acknowledgement identity")
		}
	}
	ref, err := OperationReferenceFromAck(AckResponse{Status: "accepted"}, "saved-key")
	if err != nil || ref.OperationID != "" || ref.ClientRequestID != "saved-key" {
		t.Fatalf("lost fallback key: %v", err)
	}
	for _, ref := range []OperationReference{{}, {OperationID: "18446744073709551616"}, {ClientRequestID: "tiny"}} {
		if _, err := ref.MatchesEvent(TransactionEvent{}); err == nil {
			t.Fatal("accepted invalid reference")
		}
	}
	if _, err := ref.MatchesEvent(TransactionEvent{OperationID: ptr("18446744073709551616")}); err == nil {
		t.Fatal("accepted invalid event ID")
	}
}

func TestWaitPendingThenTerminal(t *testing.T) {
	for _, terminal := range []string{"confirmed", "rejected", "failed"} {
		t.Run(terminal, func(t *testing.T) {
			reads := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				verifyRequest(t, r)
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				if !strings.HasSuffix(r.URL.Path, "/operations/000789") {
					t.Fatal("wrong operation path")
				}
				reads++
				name := "pending"
				if reads > 1 {
					name = terminal
				}
				return response(200, string(readFixture(t, "operation_"+name))), nil
			})
			result, err := c.WaitOperation(context.Background(), OperationReference{"000789", "synthetic-operation-1"}, OperationWaitOptions{Timeout: time.Second, PollInterval: time.Millisecond})
			var expected OperationStatus
			if decodeErr := json.Unmarshal(readFixture(t, "operation_"+terminal), &expected); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if err != nil || !reflect.DeepEqual(result, &expected) || reads != 2 {
				t.Fatalf("lost terminal details: %v reads=%d", err, reads)
			}
		})
	}
}

func TestWaitIdentifierConflictOnSecondPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ref := OperationReference{OperationID: "789", ClientRequestID: "synthetic-operation-1"}
		pending := string(readFixture(t, "operation_pending"))
		confirmed := strings.Replace(string(readFixture(t, "operation_confirmed")), ref.ClientRequestID, "different-key", 1)
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/operations/789") {
				t.Fatalf("unexpected status request: %s %s", r.Method, r.URL.Path)
			}
			reads++
			switch reads {
			case 1:
				return response(http.StatusOK, pending), nil
			case 2:
				return response(http.StatusOK, confirmed), nil
			default:
				t.Fatalf("unexpected status request %d", reads)
				return nil, nil
			}
		})
		result, err := c.WaitOperation(context.Background(), ref, OperationWaitOptions{})
		var protocol *ProtocolError
		if result != nil || !errors.As(err, &protocol) {
			t.Fatalf("unexpected wait outcome: result=%v err=%v", result, err)
		}
		if reads != 2 {
			t.Errorf("status requests = %d, want 2", reads)
		}
	})
}

func TestWaitUsesRefreshedDiscoveryHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const refreshedHost = "account-refreshed.example"
		const statusPath = "/v1/trading/accounts/123456/operations/789"
		requests := []struct {
			host, path, body string
		}{
			{"gateway.example", "/v1/trading/access-point?account_id=123456", `{"access_point":"https://account.example","account_id":"123456"}`},
			{"account.example", statusPath, string(readFixture(t, "operation_pending"))},
			{"gateway.example", "/v1/trading/access-point?account_id=123456", `{"access_point":"https://` + refreshedHost + `","account_id":"123456"}`},
			{refreshedHost, statusPath, string(readFixture(t, "operation_confirmed"))},
		}
		calls := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if calls >= len(requests) {
				t.Fatalf("unexpected extra request: %s %s", r.Method, r.URL)
			}
			want := requests[calls]
			calls++
			if r.Method != http.MethodGet || r.URL.Scheme != "https" || r.URL.Host != want.host || r.URL.RequestURI() != want.path {
				t.Fatalf("request %d = %s %s, want GET https://%s%s", calls, r.Method, r.URL, want.host, want.path)
			}
			verifyRequest(t, r)
			return response(http.StatusOK, want.body), nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var result *OperationStatus
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			ref := OperationReference{OperationID: "789", ClientRequestID: "synthetic-operation-1"}
			result, err = c.WaitOperation(ctx, ref, OperationWaitOptions{})
		}()
		// Refresh while the waiter is blocked on the timer after the pending response.
		synctest.Wait()
		if calls != 2 {
			t.Fatalf("requests before refresh = %d, want 2", calls)
		}
		if host, err := c.Discover(ctx, true); err != nil || host != "https://"+refreshedHost {
			t.Fatalf("refreshed Discover = %q, %v; want https://%s and no error", host, err, refreshedHost)
		}
		<-done
		if err != nil || result == nil || result.Status != OperationConfirmed {
			t.Fatalf("unexpected wait outcome: result=%v err=%v", result, err)
		}
		if calls != len(requests) {
			t.Errorf("requests = %d, want %d", calls, len(requests))
		}
	})
}

func TestWaitRateLimitedOnSecondPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const retryAfter = "Wed, 01 Jan 2025 00:01:00 GMT"
		pending := string(readFixture(t, "operation_pending"))
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/operations/789") {
				t.Fatalf("unexpected status request: %s %s", r.Method, r.URL.Path)
			}
			reads++
			switch reads {
			case 1:
				return response(http.StatusOK, pending), nil
			case 2:
				resp := response(http.StatusTooManyRequests, `{"code":4000}`)
				resp.Header.Set("Retry-After", retryAfter)
				return resp, nil
			default:
				t.Fatalf("unexpected status request %d", reads)
				return nil, nil
			}
		})
		ref := OperationReference{OperationID: "789", ClientRequestID: "synthetic-operation-1"}
		result, err := c.WaitOperation(context.Background(), ref, OperationWaitOptions{
			Timeout:      2 * time.Minute,
			PollInterval: time.Second,
		})
		var api *APIError
		if result != nil || !errors.As(err, &api) || api.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("unexpected wait outcome: result=%v err=%v", result, err)
		}
		if api.RetryAfter != retryAfter {
			t.Errorf("RetryAfter = %q, want %q", api.RetryAfter, retryAfter)
		}
		if reads != 2 {
			t.Errorf("status requests = %d, want 2", reads)
		}
	})
}

func TestWaitPendingDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pending := string(readFixture(t, "operation_pending"))
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			reads++
			return response(200, pending), nil
		})
		ref := OperationReference{"789", "synthetic-operation-1"}
		_, err := c.WaitOperation(context.Background(), ref, OperationWaitOptions{Timeout: 200 * time.Millisecond, PollInterval: time.Minute})
		var timeout *OperationWaitTimeoutError
		if !errors.As(err, &timeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wrong error: %v", err)
		}
		if timeout.Reference != ref || timeout.LastStatus == nil || timeout.LastStatus.Status != OperationPending || timeout.Attempts != 1 || reads != 1 {
			t.Fatal("lost identity or polled again")
		}
		if strings.Contains(err.Error(), "synthetic") {
			t.Fatal("identity leaked")
		}
	})
}

func TestWaitDeadlineDuringSecondPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pending := string(readFixture(t, "operation_pending"))
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			reads++
			switch reads {
			case 1:
				return response(http.StatusOK, pending), nil
			case 2:
				<-r.Context().Done()
				return nil, r.Context().Err()
			default:
				t.Fatalf("unexpected status request %d", reads)
				return nil, nil
			}
		})
		ref := OperationReference{OperationID: "789", ClientRequestID: "synthetic-operation-1"}
		_, err := c.WaitOperation(context.Background(), ref, OperationWaitOptions{
			Timeout:      2 * time.Second,
			PollInterval: time.Second,
		})
		var timeout *OperationWaitTimeoutError
		if !errors.As(err, &timeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wrong error: %v", err)
		}
		if timeout.Reference != ref || timeout.LastStatus == nil || timeout.LastStatus.OperationID != "789" || timeout.LastStatus.Status != OperationPending {
			t.Fatal("timeout lost the original reference or pending status")
		}
		if timeout.Attempts != 2 || reads != 2 {
			t.Fatalf("attempts = %d, status requests = %d, want 2 each", timeout.Attempts, reads)
		}
	})
}

func TestWaitHTTPTimeoutPrecedesWaitTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads := 0
		c, err := NewClient(Config{
			Credentials:  testCredentials(t),
			AccountID:    "123456",
			DiscoveryURL: "https://gateway.example",
			Timeout:      time.Second,
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/operations/789") {
					t.Fatalf("unexpected status request: %s %s", r.Method, r.URL.Path)
				}
				reads++
				<-r.Context().Done()
				return nil, r.Context().Err()
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)

		ref := OperationReference{OperationID: "789"}
		_, err = c.WaitOperation(context.Background(), ref, OperationWaitOptions{Timeout: time.Minute})
		var transport *TransportError
		var timeout *OperationWaitTimeoutError
		if !errors.As(err, &transport) || !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) {
			t.Fatalf("expected transport deadline error, got %T: %v", err, err)
		}
		if reads != 1 {
			t.Errorf("status requests = %d, want 1", reads)
		}
	})
}

func TestWaitCanceledBetweenPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pending := string(readFixture(t, "operation_pending"))
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			reads++
			return response(200, pending), nil
		})
		ref := OperationReference{"789", "synthetic-operation-1"}
		result := make(chan error, 1)
		go func() {
			_, err := c.WaitOperation(ctx, ref, OperationWaitOptions{Timeout: time.Minute, PollInterval: time.Minute})
			result <- err
		}()
		// The pending response has been processed and the poll timer is blocking the waiter.
		synctest.Wait()
		cancel()
		err := <-result
		var transport *TransportError
		if !errors.Is(err, context.Canceled) || !errors.As(err, &transport) {
			t.Fatalf("lost caller cancellation: %v", err)
		}
		if reads != 1 {
			t.Fatalf("status requests = %d, want 1", reads)
		}
	})
}

func TestWaitCanceledDuringSecondPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pending := string(readFixture(t, "operation_pending"))
		secondPoll := make(chan struct{})
		reads := 0
		c := makeClient(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "gateway.example" {
				return discoveryResponse(), nil
			}
			reads++
			switch reads {
			case 1:
				return response(http.StatusOK, pending), nil
			case 2:
				close(secondPoll)
				<-r.Context().Done()
				return nil, r.Context().Err()
			default:
				return nil, errors.New("unexpected additional status request")
			}
		})

		type waitResult struct {
			status *OperationStatus
			err    error
		}
		ref := OperationReference{OperationID: "789", ClientRequestID: "synthetic-operation-1"}
		done := make(chan waitResult, 1)
		go func() {
			status, err := c.WaitOperation(ctx, ref, OperationWaitOptions{Timeout: time.Minute, PollInterval: time.Second})
			done <- waitResult{status, err}
		}()
		select {
		case <-secondPoll:
			cancel()
		case result := <-done:
			t.Fatalf("wait returned before the second poll: %v", result.err)
		}
		result := <-done
		var transport *TransportError
		if result.status != nil || !errors.As(result.err, &transport) || !errors.Is(result.err, context.Canceled) {
			t.Fatalf("expected nil status and transport cancellation, got status %v, error %v", result.status, result.err)
		}
		if reads != 2 {
			t.Errorf("status requests = %d, want 2", reads)
		}
	})
}

func TestWaitCallerAndInternalDeadlines(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		callerTimeout, waitTimeout time.Duration
	}{
		{"internal deadline first", 5 * time.Second, 100 * time.Millisecond},
		{"caller deadline first", 100 * time.Millisecond, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pending := string(readFixture(t, "operation_pending"))
				reads := 0
				c := makeClient(t, func(r *http.Request) (*http.Response, error) {
					if r.URL.Host == "gateway.example" {
						return discoveryResponse(), nil
					}
					reads++
					return response(http.StatusOK, pending), nil
				})
				ref := OperationReference{"789", "synthetic-operation-1"}
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), tc.callerTimeout)
				defer cancel()
				result, err := c.WaitOperation(ctx, ref, OperationWaitOptions{
					Timeout:      tc.waitTimeout,
					PollInterval: time.Minute,
				})
				if elapsed, want := time.Since(start), min(tc.callerTimeout, tc.waitTimeout); elapsed != want {
					t.Errorf("wait elapsed = %v, want %v", elapsed, want)
				}
				var timeout *OperationWaitTimeoutError
				if result != nil || !errors.As(err, &timeout) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected nil result and wait deadline error, got result=%v err=%v", result, err)
				}
				if timeout.Reference != ref || timeout.LastStatus == nil || timeout.LastStatus.Status != OperationPending {
					t.Errorf("timeout lost the original reference or pending status: %+v", timeout)
				}
				if timeout.Attempts != 1 || reads != 1 {
					t.Errorf("attempts = %d, status requests = %d, want 1 each", timeout.Attempts, reads)
				}
			})
		})
	}
}

func TestWaitReadErrorsStop(t *testing.T) {
	for _, failure := range []string{"404", "429", "transport", "key", "id"} {
		t.Run(failure, func(t *testing.T) {
			reads := 0
			c := makeClient(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "gateway.example" {
					return discoveryResponse(), nil
				}
				reads++
				switch failure {
				case "404":
					return response(404, `{"code":4000}`), nil
				case "429":
					resp := response(429, `{"code":4000}`)
					resp.Header.Set("Retry-After", "7")
					return resp, nil
				case "transport":
					return nil, errors.New("synthetic transport")
				}
				body := string(readFixture(t, "operation_pending"))
				if failure == "key" {
					body = strings.ReplaceAll(body, "synthetic-operation-1", "different-key")
				} else {
					body = strings.ReplaceAll(body, `"789"`, `"790"`)
				}
				return response(200, body), nil
			})
			result, err := c.WaitOperation(context.Background(), OperationReference{"789", "synthetic-operation-1"}, OperationWaitOptions{})
			var api *APIError
			var transport *TransportError
			var protocol *ProtocolError
			valid := errors.As(err, &protocol)
			switch failure {
			case "404":
				valid = errors.As(err, &api) && api.StatusCode == http.StatusNotFound
			case "429":
				valid = errors.As(err, &api) && api.StatusCode == http.StatusTooManyRequests
				if valid && api.RetryAfter != "7" {
					t.Errorf("RetryAfter = %q, want %q", api.RetryAfter, "7")
				}
			case "transport":
				valid = errors.As(err, &transport)
			}
			if !valid || result != nil || reads != 1 {
				t.Fatalf("unexpected wait outcome: result=%v err=%v reads=%d", result, err, reads)
			}
		})
	}
}

func TestWaitInvalidAndAlreadyCanceled(t *testing.T) {
	c := makeClient(t, func(r *http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
	for _, tc := range []struct {
		ref     OperationReference
		options OperationWaitOptions
	}{
		{OperationReference{}, OperationWaitOptions{}},
		{OperationReference{ClientRequestID: "saved-key"}, OperationWaitOptions{}},
		{OperationReference{OperationID: "789"}, OperationWaitOptions{Timeout: -1}},
		{OperationReference{OperationID: "789"}, OperationWaitOptions{PollInterval: -1}},
	} {
		if _, err := c.WaitOperation(context.Background(), tc.ref, tc.options); err == nil {
			t.Fatal("invalid wait accepted")
		}
	}
	ref := OperationReference{OperationID: "789"}
	if _, err := c.WaitOperation(nil, ref, OperationWaitOptions{}); err == nil {
		t.Fatal("nil context accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.WaitOperation(ctx, ref, OperationWaitOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
	ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	_, err := c.WaitOperation(ctx, ref, OperationWaitOptions{})
	var timeout *OperationWaitTimeoutError
	if !errors.As(err, &timeout) || timeout.Attempts != 0 || timeout.LastStatus != nil {
		t.Fatalf("lost expired context: %v", err)
	}
}

func TestWaitRealTLSDeadlineAndCancellation(t *testing.T) {
	for _, phase := range []string{"discovery", "headers", "body"} {
		for _, cancelCaller := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancel=%v", phase, cancelCaller), func(t *testing.T) {
				entered, closed := make(chan struct{}), make(chan struct{})
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, err := io.ReadAll(r.Body)
					if err != nil || len(body) != 0 {
						t.Error("unexpected GET body")
						return
					}
					// Server requests use NoBody; the shared client verifier expects nil.
					r.Body = nil
					verifyRequest(t, r)
					if strings.HasSuffix(r.URL.Path, "access-point") && phase != "discovery" {
						fmt.Fprintf(w, `{"access_point":"https://%s","account_id":"123456"}`, r.Host)
						return
					}
					if phase == "body" {
						w.Header().Set("Content-Length", "100")
						w.WriteHeader(200)
						w.(http.Flusher).Flush()
					}
					close(entered)
					<-r.Context().Done()
					close(closed)
				}))
				defer server.Close()
				c := tlsClient(t, server, 5*time.Second)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				timeout := 500 * time.Millisecond
				if cancelCaller {
					timeout = 5 * time.Second
				}
				result := make(chan error, 1)
				go func() {
					_, err := c.WaitOperation(ctx, OperationReference{OperationID: "789"}, OperationWaitOptions{Timeout: timeout})
					result <- err
				}()
				awaitSignal(t, entered)
				if cancelCaller {
					cancel()
				}
				err := awaitError(t, result)
				if cancelCaller {
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("lost cancel: %v", err)
					}
				} else {
					var expired *OperationWaitTimeoutError
					if !errors.As(err, &expired) || expired.LastStatus != nil || expired.Attempts != 1 {
						t.Fatalf("lost wait timeout: %v", err)
					}
				}
				awaitSignal(t, closed)
			})
		}
	}
}

func TestWaitDiscoveryGateDeadline(t *testing.T) {
	c := makeClient(t, func(r *http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
	c.discoveryGate <- struct{}{}
	defer func() { <-c.discoveryGate }()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := c.WaitOperation(ctx, OperationReference{OperationID: "789"}, OperationWaitOptions{})
	var timeout *OperationWaitTimeoutError
	if !errors.As(err, &timeout) || timeout.LastStatus != nil {
		t.Fatalf("gate wait did not expire: %v", err)
	}
}
