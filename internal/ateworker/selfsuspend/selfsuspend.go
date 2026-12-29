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

// Package selfsuspend serves the endpoint an actor calls to suspend itself:
// PUT $ATE_ENDPOINT/v1/suspend on its own gateway address.
//
// A handler is bound to one activation of one actor. The listener lives in
// that actor's gateway namespace, so the caller's identity is where the
// request arrived, never anything in it. The handler answers 202 before it
// asks for the suspend: the suspend checkpoints the caller, so it cannot wait
// for the answer, and the request it sent must not be what cancels the call.
//
// The handler holds no actor lock. The suspend comes back to the worker as a
// Checkpoint, which takes the actor's lock (see package suspend).
package selfsuspend

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"go.ate.dev/substrate/internal/proto/ateletpb"
)

const (
	// Path is where the endpoint is served.
	Path = "/v1/suspend"
	// ActivationHeader names the activation a request was decided under. The
	// worker sends it on every wakeup probe request, so the actor learns it at
	// each Run and Restore.
	ActivationHeader = "Activation-Id"
	// maxBodyBytes bounds the optional JSON SuspendOptions.
	maxBodyBytes = 4 << 10
)

// RequestFunc asks the control plane to suspend the actor in the named
// activation. It runs after the actor has its answer, on the context of the
// Calls that started it, never on the actor's request.
type RequestFunc func(ctx context.Context, activationUID string, mode ateletpb.DurabilityMode) error

// Calls runs the suspend requests of one worker and lets it wait for them. Its
// context lives as long as the worker, not as long as an activation: an
// activation ends with the checkpoint the request asked for, and canceling the
// request there could leave the actor SUSPENDING.
type Calls struct {
	ctx context.Context
	wg  sync.WaitGroup
}

// NewCalls returns Calls whose requests run on ctx.
func NewCalls(ctx context.Context) *Calls {
	return &Calls{ctx: ctx}
}

func (c *Calls) start(fn func(context.Context)) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		fn(c.ctx)
	}()
}

// Wait blocks until every started request has returned or ctx ends, and
// reports whether they all returned.
func (c *Calls) Wait(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// Handler serves the endpoint for one activation.
type Handler struct {
	actorUID      string
	activationUID string
	calls         *Calls
	request       RequestFunc
	// inFlight keeps one request per activation. A repeat while one runs is
	// answered as accepted and starts nothing.
	inFlight atomic.Bool
}

// NewHandler binds the endpoint to one activation. actorUID is for logs only.
func NewHandler(actorUID, activationUID string, calls *Calls, request RequestFunc) *Handler {
	return &Handler{actorUID: actorUID, activationUID: activationUID, calls: calls, request: request}
}

// ServeHTTP answers 202 and then asks for the suspend, or refuses the request.
// It never sends CORS headers.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != Path {
		http.NotFound(w, r)
		return
	}
	// PUT only. A web page in a browser the actor runs can send a POST
	// without a CORS preflight; a PUT needs one, and this endpoint answers no
	// preflight.
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", http.MethodPut)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// DNS rebinding can make a page same-origin with this address, so a
	// request must name the address itself.
	if !hostIsIP(r.Host) {
		http.Error(w, "host must be an IP address", http.StatusForbidden)
		return
	}
	// The activation the actor decided under. A different one means the actor
	// was suspended and woken since, and this request is about the past.
	if values, ok := r.Header[http.CanonicalHeaderKey(ActivationHeader)]; ok {
		if len(values) != 1 || values[0] != h.activationUID {
			slog.WarnContext(r.Context(), "Refusing a self-suspend request from another activation",
				slog.String("actorUID", h.actorUID),
				slog.String("activationUID", h.activationUID),
				slog.Any("requestedActivationUID", values))
			http.Error(w, "activation changed", http.StatusConflict)
			return
		}
	}
	mode, status, err := readMode(w, r)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}

	// The value compared above is the value sent: the handler's activation
	// never changes.
	activationUID := h.activationUID
	started := h.inFlight.CompareAndSwap(false, true)

	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusAccepted)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	if !started {
		return
	}
	// SANDBOX HOOK (#7788 sandbox only, never in the patch): delay the worker's
	// call by X-Sandbox-Delay-Seconds, to test the stale guard downstream.
	var delay time.Duration
	if v := r.Header.Get("X-Sandbox-Delay-Seconds"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 120 {
			delay = time.Duration(n) * time.Second
		}
	}
	h.calls.start(func(ctx context.Context) {
		defer h.inFlight.Store(false)
		if delay > 0 {
			slog.InfoContext(ctx, "SANDBOX HOOK: delaying the self-suspend request", slog.String("actorUID", h.actorUID), slog.Duration("delay", delay))
			time.Sleep(delay)
		}
		if err := h.request(ctx, activationUID, mode); err != nil {
			slog.WarnContext(ctx, "Self-suspend request failed",
				slog.String("actorUID", h.actorUID),
				slog.String("activationUID", activationUID),
				slog.String("mode", mode.String()),
				slog.Any("err", err))
			return
		}
		slog.InfoContext(ctx, "Self-suspend request completed",
			slog.String("actorUID", h.actorUID),
			slog.String("activationUID", activationUID),
			slog.String("mode", mode.String()))
	})
}

// readMode reads the optional JSON SuspendOptions.
func readMode(w http.ResponseWriter, r *http.Request) (ateletpb.DurabilityMode, int, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return 0, http.StatusRequestEntityTooLarge, errors.New("body too large")
		}
		return 0, http.StatusBadRequest, errors.New("cannot read body")
	}
	if len(body) == 0 {
		return ateletpb.DurabilityMode_DURABILITY_MODE_UNSPECIFIED, 0, nil
	}
	var opts ateletpb.SuspendOptions
	if err := protojson.Unmarshal(body, &opts); err != nil {
		return 0, http.StatusBadRequest, errors.New("body must be JSON SuspendOptions")
	}
	switch mode := opts.GetMode(); mode {
	case ateletpb.DurabilityMode_DURABILITY_MODE_UNSPECIFIED,
		ateletpb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		ateletpb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS:
		return mode, 0, nil
	default:
		return 0, http.StatusBadRequest, errors.New("unknown mode")
	}
}

// hostIsIP reports whether a Host header names an IP literal, with or
// without a port.
func hostIsIP(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	_, err := netip.ParseAddr(host)
	return err == nil
}
