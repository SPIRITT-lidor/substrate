// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package selfsuspend

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/proto/ateletpb"
)

const (
	testActor      = "actor-uid-1"
	testActivation = "activation-1"
)

// call is one RequestFunc invocation.
type call struct {
	activationUID string
	mode          ateletpb.DurabilityMode
}

// fakeRequest records calls. If block is set, each call waits for it to close.
type fakeRequest struct {
	block chan struct{}
	mu    sync.Mutex
	got   []call
	ctxs  []context.Context
	// entered receives once per call, before it blocks.
	entered chan struct{}
}

func newFakeRequest(block bool) *fakeRequest {
	f := &fakeRequest{entered: make(chan struct{}, 16)}
	if block {
		f.block = make(chan struct{})
	}
	return f
}

func (f *fakeRequest) request(ctx context.Context, activationUID string, mode ateletpb.DurabilityMode) error {
	f.mu.Lock()
	f.got = append(f.got, call{activationUID, mode})
	f.ctxs = append(f.ctxs, ctx)
	f.mu.Unlock()
	f.entered <- struct{}{}
	if f.block != nil {
		<-f.block
	}
	return nil
}

func (f *fakeRequest) calls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.got...)
}

func newTestHandler(t *testing.T, f *fakeRequest) (*Handler, *Calls) {
	t.Helper()
	calls := NewCalls(context.Background())
	t.Cleanup(func() {
		if f.block != nil {
			select {
			case <-f.block:
			default:
				close(f.block)
			}
		}
		calls.Wait(context.Background())
	})
	return NewHandler(testActor, testActivation, calls, f.request), calls
}

func put(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPut, "http://169.254.17.1:8"+Path, strings.NewReader(body))
	return r
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func waitEntered(t *testing.T, f *fakeRequest) {
	t.Helper()
	select {
	case <-f.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the suspend was never requested")
	}
}

// headerRecorder notes whether the status was written, so the request can
// check that it runs only after the actor has its answer.
type headerRecorder struct {
	*httptest.ResponseRecorder
	wrote   atomic.Bool
	flushed atomic.Bool
}

func (r *headerRecorder) WriteHeader(code int) {
	r.ResponseRecorder.WriteHeader(code)
	r.wrote.Store(true)
}

func (r *headerRecorder) Flush() {
	r.ResponseRecorder.Flush()
	r.flushed.Store(true)
}

func TestAcceptedIsWrittenBeforeTheSuspendIsRequested(t *testing.T) {
	w := &headerRecorder{ResponseRecorder: httptest.NewRecorder()}
	var answeredFirst atomic.Bool
	entered := make(chan struct{})
	calls := NewCalls(context.Background())
	h := NewHandler(testActor, testActivation, calls, func(context.Context, string, ateletpb.DurabilityMode) error {
		answeredFirst.Store(w.wrote.Load() && w.flushed.Load())
		close(entered)
		return nil
	})
	h.ServeHTTP(w, put(""))
	<-entered
	calls.Wait(context.Background())
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", w.Code)
	}
	if got := w.Header().Get("Connection"); got != "close" {
		t.Errorf("Connection = %q, want close", got)
	}
	if !answeredFirst.Load() {
		t.Error("the suspend was requested before 202 was written and flushed")
	}
}

// Over a real connection: the actor gets 202 while the suspend is still
// blocked, so the answer cannot depend on the call.
func TestAcceptedWhileTheSuspendIsBlocked(t *testing.T) {
	f := newFakeRequest(true)
	h, _ := newTestHandler(t, f)
	srv := httptest.NewServer(h)
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+Path, nil)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	waitEntered(t, f)
}

func TestTheActorsRequestEndingDoesNotStopTheCall(t *testing.T) {
	f := newFakeRequest(true)
	h, _ := newTestHandler(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	if w := serve(h, put("").WithContext(ctx)); w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", w.Code)
	}
	waitEntered(t, f)
	cancel()
	f.mu.Lock()
	callCtx := f.ctxs[0]
	f.mu.Unlock()
	if err := callCtx.Err(); err != nil {
		t.Errorf("the call's context ended with the actor's request: %v", err)
	}
}

func TestModeFromTheBody(t *testing.T) {
	for body, want := range map[string]ateletpb.DurabilityMode{
		"":                                       ateletpb.DurabilityMode_DURABILITY_MODE_UNSPECIFIED,
		"{}":                                     ateletpb.DurabilityMode_DURABILITY_MODE_UNSPECIFIED,
		`{"mode":"DURABILITY_MODE_SYNCHRONOUS"}`: ateletpb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		`{"mode":"DURABILITY_MODE_ASYNCHRONOUS"}`: ateletpb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
	} {
		t.Run(body, func(t *testing.T) {
			f := newFakeRequest(false)
			h, calls := newTestHandler(t, f)
			if w := serve(h, put(body)); w.Code != http.StatusAccepted {
				t.Fatalf("status = %d (%s), want 202", w.Code, w.Body)
			}
			calls.Wait(context.Background())
			if got := f.calls(); len(got) != 1 || got[0] != (call{testActivation, want}) {
				t.Errorf("calls = %v, want one with %v", got, want)
			}
		})
	}
}

func TestRefusals(t *testing.T) {
	tests := []struct {
		name string
		req  func() *http.Request
		want int
	}{
		{"bad JSON", func() *http.Request { return put("{") }, http.StatusBadRequest},
		{"unknown field", func() *http.Request { return put(`{"uid":"x"}`) }, http.StatusBadRequest},
		{"unknown mode name", func() *http.Request { return put(`{"mode":"DURABILITY_MODE_LATER"}`) }, http.StatusBadRequest},
		{"mode out of range", func() *http.Request { return put(`{"mode":3}`) }, http.StatusBadRequest},
		{"body too large", func() *http.Request {
			return put(`{"mode":"DURABILITY_MODE_SYNCHRONOUS"` + strings.Repeat(" ", maxBodyBytes) + `}`)
		}, http.StatusRequestEntityTooLarge},
		{"GET", func() *http.Request { return httptest.NewRequest(http.MethodGet, "http://169.254.17.1:8"+Path, nil) }, http.StatusMethodNotAllowed},
		{"POST", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "http://169.254.17.1:8"+Path, strings.NewReader(""))
			r.Header.Set("Content-Type", "text/plain")
			return r
		}, http.StatusMethodNotAllowed},
		{"POST with JSON", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "http://169.254.17.1:8"+Path, strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/json")
			return r
		}, http.StatusMethodNotAllowed},
		{"OPTIONS preflight", func() *http.Request {
			r := httptest.NewRequest(http.MethodOptions, "http://169.254.17.1:8"+Path, nil)
			r.Header.Set("Origin", "http://169.254.17.1:8")
			r.Header.Set("Access-Control-Request-Method", http.MethodPut)
			return r
		}, http.StatusMethodNotAllowed},
		{"other path", func() *http.Request {
			return httptest.NewRequest(http.MethodPut, "http://169.254.17.1:8/v1/suspend/x", nil)
		}, http.StatusNotFound},
		{"host name", func() *http.Request {
			r := put("")
			r.Host = "rebound.example:8"
			return r
		}, http.StatusForbidden},
		{"host name without port", func() *http.Request {
			r := put("")
			r.Host = "localhost"
			return r
		}, http.StatusForbidden},
		{"empty host", func() *http.Request {
			r := put("")
			r.Host = ""
			return r
		}, http.StatusForbidden},
		{"old activation", func() *http.Request {
			r := put("")
			r.Header.Set(ActivationHeader, "activation-0")
			return r
		}, http.StatusConflict},
		{"empty activation", func() *http.Request {
			r := put("")
			r.Header.Set(ActivationHeader, "")
			return r
		}, http.StatusConflict},
		{"two activations", func() *http.Request {
			r := put("")
			r.Header.Add(ActivationHeader, testActivation)
			r.Header.Add(ActivationHeader, "activation-0")
			return r
		}, http.StatusConflict},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeRequest(false)
			h, calls := newTestHandler(t, f)
			w := serve(h, tc.req())
			if w.Code != tc.want {
				t.Errorf("status = %d (%s), want %d", w.Code, w.Body, tc.want)
			}
			if tc.want == http.StatusMethodNotAllowed {
				if got := w.Header().Get("Allow"); got != http.MethodPut {
					t.Errorf("Allow = %q, want PUT", got)
				}
			}
			assertNoCORS(t, w.Header())
			calls.Wait(context.Background())
			if got := f.calls(); len(got) != 0 {
				t.Errorf("a refused request asked for a suspend: %v", got)
			}
		})
	}
}

func TestIPHostsAreAccepted(t *testing.T) {
	for _, host := range []string{"169.254.17.1:8", "169.254.17.1", "[fd00:169:254::1]:8", "[fd00:169:254::1]"} {
		t.Run(host, func(t *testing.T) {
			f := newFakeRequest(false)
			h, calls := newTestHandler(t, f)
			r := put("")
			r.Host = host
			if w := serve(h, r); w.Code != http.StatusAccepted {
				t.Errorf("status = %d (%s), want 202", w.Code, w.Body)
			}
			calls.Wait(context.Background())
		})
	}
}

// The activation the actor names is the one that is sent, and only if it is
// the handler's own. Without the header the handler's activation is sent.
func TestActivationHeader(t *testing.T) {
	for name, header := range map[string]*string{"matching": ptr(testActivation), "absent": nil} {
		t.Run(name, func(t *testing.T) {
			f := newFakeRequest(false)
			h, calls := newTestHandler(t, f)
			r := put("")
			if header != nil {
				r.Header.Set(ActivationHeader, *header)
			}
			if w := serve(h, r); w.Code != http.StatusAccepted {
				t.Fatalf("status = %d (%s), want 202", w.Code, w.Body)
			}
			calls.Wait(context.Background())
			if got := f.calls(); len(got) != 1 || got[0].activationUID != testActivation {
				t.Errorf("calls = %v, want one for %s", got, testActivation)
			}
		})
	}
}

func TestNoCORSOnAccept(t *testing.T) {
	f := newFakeRequest(false)
	h, calls := newTestHandler(t, f)
	r := put("")
	r.Header.Set("Origin", "http://page.example")
	w := serve(h, r)
	calls.Wait(context.Background())
	assertNoCORS(t, w.Header())
}

func TestOneCallInFlightPerActivation(t *testing.T) {
	f := newFakeRequest(true)
	h, calls := newTestHandler(t, f)
	for i := range 3 {
		if w := serve(h, put("")); w.Code != http.StatusAccepted {
			t.Fatalf("request %d: status = %d, want 202", i, w.Code)
		}
	}
	waitEntered(t, f)
	if got := len(f.calls()); got != 1 {
		t.Fatalf("calls while one is in flight = %d, want 1", got)
	}
	close(f.block)
	calls.Wait(context.Background())
	// Once it has returned, the actor may ask again.
	if w := serve(h, put("")); w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", w.Code)
	}
	waitEntered(t, f)
	calls.Wait(context.Background())
	if got := len(f.calls()); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
}

func TestCallsWaitStopsAtItsDeadline(t *testing.T) {
	f := newFakeRequest(true)
	h, calls := newTestHandler(t, f)
	serve(h, put(""))
	waitEntered(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if calls.Wait(ctx) {
		t.Fatal("Wait() reported done while a call was blocked")
	}
	close(f.block)
	if !calls.Wait(context.Background()) {
		t.Fatal("Wait() did not report done after the call returned")
	}
}

func assertNoCORS(t *testing.T, h http.Header) {
	t.Helper()
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), "access-control-") {
			t.Errorf("response carries CORS header %s", k)
		}
	}
}

func ptr[T any](v T) *T { return &v }
