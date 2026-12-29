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

package actornet

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.ate.dev/substrate/internal/netns"
)

const (
	// ControlPort is where the worker serves an actor's own requests to it,
	// on the actor's gateway address. No capability is needed: the gateway
	// namespace sets ip_unprivileged_port_start to 0.
	ControlPort = 8

	// ControlEndpoint is the base URL an actor reaches it at, given to the
	// actor as ATE_ENDPOINT.
	ControlEndpoint = "http://" + ActorVethGateway + ":8"
)

// controlCloser stops the control server: its listener and every connection.
type controlCloser struct{ srv *http.Server }

func (c controlCloser) Close() error { return c.srv.Close() }

// serveControl opens the control listener in the actor's gateway namespace.
// It is a wildcard listener, so both gateway addresses reach it, and only the
// actor on the other end of this namespace's link can. The returned function
// serves until the closer is closed.
func serveControl(ctx context.Context, ns netns.Handle, handler http.Handler) (io.Closer, func(), error) {
	listeners, err := netns.Listen(ctx, ns, []uint16{ControlPort})
	if err != nil {
		return nil, nil, err
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	l := listeners[0]
	serve := func() {
		if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.WarnContext(ctx, "Sandbox control listener stopped", slog.String("port", strconv.Itoa(ControlPort)), slog.Any("err", err))
		}
	}
	return controlCloser{srv}, serve, nil
}
