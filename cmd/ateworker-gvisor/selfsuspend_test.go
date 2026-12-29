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

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencontainers/runtime-spec/specs-go"

	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/ateworker/selfsuspend"
	"go.ate.dev/substrate/internal/ateworker/suspend"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/wakeupprobe"
)

// fakeSuspender records suspend requests. If block is set, each waits for it.
type fakeSuspender struct {
	block   chan struct{}
	entered chan struct{}

	mu   sync.Mutex
	got  []suspend.Actor
	opts []suspend.Options
	ctxs []context.Context
}

func newFakeSuspender(block bool) *fakeSuspender {
	f := &fakeSuspender{entered: make(chan struct{}, 8)}
	if block {
		f.block = make(chan struct{})
	}
	return f
}

func (f *fakeSuspender) RequestSuspend(ctx context.Context, actor suspend.Actor, opts suspend.Options) error {
	f.mu.Lock()
	f.got = append(f.got, actor)
	f.opts = append(f.opts, opts)
	f.ctxs = append(f.ctxs, ctx)
	f.mu.Unlock()
	f.entered <- struct{}{}
	if f.block != nil {
		<-f.block
	}
	return nil
}

var testSelfSuspendActor = resources.ActorAttribution{
	Ref: resources.ActorRef{Atespace: "team-a", Name: "actor-1"},
	UID: "actor-a",
}

func putSelfSuspend(t *testing.T, h http.Handler, body string, header map[string]string) int {
	t.Helper()
	r := httptest.NewRequest(http.MethodPut, "http://169.254.17.1:8"+selfsuspend.Path, strings.NewReader(body))
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

// The endpoint asks for the suspend of the actor it is bound to, in the
// activation it is bound to, with the mode the actor chose.
func TestSelfSuspendRequestsTheBoundActivation(t *testing.T) {
	f := newFakeSuspender(false)
	s := &AteWorkerService{suspender: f, selfSuspends: selfsuspend.NewCalls(context.Background())}
	h := s.selfSuspendHandler(testSelfSuspendActor, "activation-1")
	if code := putSelfSuspend(t, h, `{"mode":"DURABILITY_MODE_SYNCHRONOUS"}`, map[string]string{wakeupprobe.ActivationHeader: "activation-1"}); code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", code)
	}
	s.selfSuspends.Wait(context.Background())
	want := suspend.Actor{Atespace: "team-a", Name: "actor-1", UID: "actor-a", ActivationUID: "activation-1"}
	if len(f.got) != 1 || f.got[0] != want || f.opts[0].Mode != ateletpb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
		t.Errorf("requests = %v %v, want %v synchronous", f.got, f.opts, want)
	}
}

// A request decided under an earlier activation is refused, and nothing is
// requested: the actor was suspended and woken since.
func TestSelfSuspendRefusesAnOldActivation(t *testing.T) {
	f := newFakeSuspender(false)
	s := &AteWorkerService{suspender: f, selfSuspends: selfsuspend.NewCalls(context.Background())}
	h := s.selfSuspendHandler(testSelfSuspendActor, "activation-2")
	if code := putSelfSuspend(t, h, "", map[string]string{wakeupprobe.ActivationHeader: "activation-1"}); code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	s.selfSuspends.Wait(context.Background())
	if len(f.got) != 0 {
		t.Errorf("an old activation's request asked for a suspend: %v", f.got)
	}
}

func TestSelfSuspendHeaderMatchesTheProbe(t *testing.T) {
	if selfsuspend.ActivationHeader != wakeupprobe.ActivationHeader {
		t.Errorf("the endpoint reads %q but the probe sends %q", selfsuspend.ActivationHeader, wakeupprobe.ActivationHeader)
	}
}

func TestSelfSuspendClosedWithoutARequester(t *testing.T) {
	s := &AteWorkerService{}
	if h := s.selfSuspendHandler(testSelfSuspendActor, "activation-1"); h != nil {
		t.Error("a worker that cannot reach atelet serves the endpoint")
	}
}

// The suspend ends the activation with a checkpoint, which unhosts the actor.
// That must not cancel the request that asked for it.
func TestUnhostDoesNotCancelAPendingSelfSuspend(t *testing.T) {
	f := newFakeSuspender(true)
	s := &AteWorkerService{
		locks:        actorlock.New(),
		actors:       map[string]*hostedActor{},
		maxActors:    1,
		suspender:    f,
		selfSuspends: selfsuspend.NewCalls(context.Background()),
	}
	hosted, _, err := s.admitActor(testSelfSuspendActor, "activation-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	h := s.selfSuspendHandler(hosted.attribution, hosted.activationUID)
	if code := putSelfSuspend(t, h, "", nil); code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", code)
	}
	<-f.entered
	if err := s.unhostActor(context.Background(), testSelfSuspendActor.UID); err != nil {
		t.Fatalf("unhostActor: %v", err)
	}
	if err := hosted.ctx.Err(); err == nil {
		t.Fatal("unhost left the activation's context running; the test proves nothing")
	}
	f.mu.Lock()
	callCtx := f.ctxs[0]
	f.mu.Unlock()
	if err := callCtx.Err(); err != nil {
		t.Errorf("unhost canceled the pending self-suspend: %v", err)
	}
	close(f.block)
	s.selfSuspends.Wait(context.Background())
}

// Shutdown waits for a self-suspend still in flight, as for a synchronous one
// asked for at SIGTERM, until the shutdown deadline and no longer.
func TestGracefulShutdownWaitsForASelfSuspend(t *testing.T) {
	for _, release := range []bool{true, false} {
		name := map[bool]string{true: "returns when the request does", false: "gives up at the deadline"}[release]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeSuspender(true)
				s := &AteWorkerService{
					locks:        actorlock.New(),
					inFlight:     actorlock.NewInFlight(),
					actors:       map[string]*hostedActor{},
					maxActors:    1,
					suspender:    f,
					selfSuspends: selfsuspend.NewCalls(context.Background()),
				}
				h := s.selfSuspendHandler(testSelfSuspendActor, "activation-1")
				putSelfSuspend(t, h, `{"mode":"DURABILITY_MODE_SYNCHRONOUS"}`, nil)
				<-f.entered

				start := time.Now()
				returned := make(chan struct{})
				go func() {
					defer close(returned)
					s.gracefulShutdown(context.Background())
				}()
				synctest.Wait()
				select {
				case <-returned:
					t.Fatal("shutdown returned while a self-suspend was in flight")
				default:
				}
				if release {
					time.Sleep(time.Minute)
					close(f.block)
					<-returned
					if got := time.Since(start); got >= workloadGracePeriod {
						t.Errorf("shutdown took %v, want it to end with the request", got)
					}
					return
				}
				<-returned
				if got := time.Since(start); got != workloadGracePeriod {
					t.Errorf("shutdown gave up after %v, want the grace period %v", got, workloadGracePeriod)
				}
				close(f.block)
				s.selfSuspends.Wait(context.Background())
			})
		})
	}
}

// ATE_ENDPOINT reaches the application containers only when the worker sets
// ateEndpoint, which only RunWorkload does: a restore writes the spec it had.
// A container's own value wins.
func TestWriteSpecGivesATEEndpointOnlyOnRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		endpoint string
		env      []string
		want     []string
	}{
		"cold start":      {endpoint: "http://169.254.17.1:8", env: []string{"A=1"}, want: []string{"A=1", "ATE_ENDPOINT=http://169.254.17.1:8"}},
		"restore":         {endpoint: "", env: []string{"A=1"}, want: []string{"A=1"}},
		"container's own": {endpoint: "http://169.254.17.1:8", env: []string{"ATE_ENDPOINT=x"}, want: []string{"ATE_ENDPOINT=x"}},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			actorDirs := &ateworkerpb.ActorDirs{RootDir: root, OciBundleDir: filepath.Join(root, "bundles")}
			r := &runsc{
				actorUID:    "uid-a",
				actorDirs:   actorDirs,
				containers:  []*ateworkerpb.Container{{Name: "app", ContainerSpec: &ateworkerpb.ContainerSpec{Args: []string{"/app"}, Env: tc.env}}},
				ateEndpoint: tc.endpoint,
			}
			if err := os.MkdirAll(ociBundlePath(actorDirs, "app"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := r.writeSpec("app"); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(ociBundlePath(actorDirs, "app"), "config.json"))
			if err != nil {
				t.Fatal(err)
			}
			var spec specs.Spec
			if err := json.Unmarshal(b, &spec); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(spec.Process.Env, tc.want) {
				t.Errorf("env = %v, want %v", spec.Process.Env, tc.want)
			}
			// The sandbox has no process to give it to.
			if err := r.writeSpec(ocispec.SandboxID); err != nil {
				t.Fatal(err)
			}
		})
	}
}
