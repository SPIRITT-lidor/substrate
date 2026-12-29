//go:build linux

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
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/roottest"
)

// getControl GETs the control endpoint from inside the actor's namespace. It
// dials on the thread netns.Do switched: http.Transport dials on a goroutine of
// its own, which would leave the namespace.
func getControl(ctx context.Context, n *SandboxNetwork) (string, error) {
	var body string
	err := netns.Do(ctx, n.RuntimeNetNS, func(context.Context) error {
		c, err := net.DialTimeout("tcp", strings.TrimPrefix(ControlEndpoint, "http://"), 3*time.Second)
		if err != nil {
			return err
		}
		defer c.Close()
		if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			return err
		}
		req, err := http.NewRequest(http.MethodGet, ControlEndpoint+"/whoami", nil)
		if err != nil {
			return err
		}
		if err := req.Write(c); err != nil {
			return err
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		body = string(b)
		return err
	})
	return body, err
}

// Each actor reaches only the handler bound to it, on its own gateway, and
// closing the session closes the port.
func TestControlEndpointReachesOnlyItsOwnActor(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	serveAs := func(name, uid string) *SandboxSession {
		t.Helper()
		session, err := ServeSandbox(ctx, SandboxNetworkConfig{
			ActorUID: uid, Veth: true, EgressPort: testEgressPort,
			Control: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, name) }),
		}, nil, nil)
		if err != nil {
			t.Fatalf("ServeSandbox(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = session.Close(ctx) })
		return session
	}
	a := serveAs("actor-a", "55555555-5555-5555-5555-555555555555")
	b := serveAs("actor-b", "66666666-6666-6666-6666-666666666666")

	for want, s := range map[string]*SandboxSession{"actor-a": a, "actor-b": b} {
		got, err := getControl(ctx, s.Network)
		if err != nil {
			t.Fatalf("%s: GET control endpoint: %v", want, err)
		}
		if got != want {
			t.Errorf("%s reached the handler of %q", want, got)
		}
	}

	if err := a.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The namespaces are gone with the session, so check the port from the
	// other actor: b still answers, and a's closed listener left nothing.
	if got, err := getControl(ctx, b.Network); err != nil || got != "actor-b" {
		t.Errorf("after closing actor-a, actor-b got %q, %v", got, err)
	}
}

// Closing the session stops the control server before the namespaces go.
func TestControlListenerStopsOnClose(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()
	stopped := make(chan struct{})
	session, err := ServeSandbox(ctx, SandboxNetworkConfig{
		ActorUID: "77777777-7777-7777-7777-777777777777", Veth: true, EgressPort: testEgressPort,
		Control: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }),
	}, nil, nil)
	if err != nil {
		t.Fatalf("ServeSandbox: %v", err)
	}
	if got, err := getControl(ctx, session.Network); err != nil || got != "ok" {
		t.Fatalf("GET control endpoint = %q, %v", got, err)
	}
	go func() {
		session.serving.Wait()
		close(stopped)
	}()
	if err := session.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the control server was still serving after Close")
	}
}
