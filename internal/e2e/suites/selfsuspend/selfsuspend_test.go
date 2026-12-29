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

// Package selfsuspend is the #7788 sandbox: an actor suspends itself with
// PUT $ATE_ENDPOINT/v1/suspend. Each case logs a "RESULT" line with what it
// saw, so a run that fails still says what happened.
package selfsuspend

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

type env struct {
	ctx     context.Context
	clients *e2e.Clients
	rc      *e2e.RouterClient
	tmpl    *ateapi.ActorTemplate
	atesp   string
}

func setup(t *testing.T) *env {
	t.Helper()
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	atespace, tmpl := e2e.DeployProbe(t, "selfsuspend", e2e.WithoutGoldenSnapshot())
	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	t.Cleanup(func() { rc.Close() })
	return &env{ctx: ctx, clients: e2e.GetClients(), rc: rc, tmpl: tmpl, atesp: atespace}
}

func (e *env) create(t *testing.T, name string) *ateapi.ObjectRef {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: e.atesp, Name: name}
	if _, err := e.clients.SubstrateAPI.CreateActor(e.ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
		ActorTemplate: e2e.TemplateRef(e.tmpl),
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", name, err)
	}
	t.Cleanup(func() {
		_, _ = e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{Actor: ref})
	})
	return ref
}

func (e *env) resume(t *testing.T, ref *ateapi.ObjectRef) *ateapi.Actor {
	t.Helper()
	resp, err := e2e.ResumeActorAwaitCapacity(t, e.ctx, e.clients, &ateapi.ResumeActorRequest{Actor: ref})
	if err != nil {
		t.Fatalf("ResumeActor %q: %v", ref.Name, err)
	}
	return resp.GetActor()
}

func (e *env) get(t *testing.T, ref *ateapi.ObjectRef) *ateapi.Actor {
	t.Helper()
	a, err := e.clients.SubstrateAPI.GetActor(e.ctx, &ateapi.GetActorRequest{Actor: ref})
	if err != nil {
		t.Fatalf("GetActor %q: %v", ref.Name, err)
	}
	return a
}

// waitState polls until the actor is in one of want, or timeout. It returns
// the last actor and every state it saw, in order.
func (e *env) waitState(t *testing.T, ref *ateapi.ObjectRef, timeout time.Duration, want ...ateapi.ActorState) (*ateapi.Actor, []string, bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var seen []string
	for {
		a := e.get(t, ref)
		s := a.GetStatus().GetState()
		if len(seen) == 0 || seen[len(seen)-1] != s.String() {
			seen = append(seen, s.String())
		}
		for _, w := range want {
			if s == w {
				return a, seen, true
			}
		}
		if time.Now().After(deadline) {
			return a, seen, false
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// call GETs a probe path through the router. The body is decoded into out if
// the call answers; errors are returned, not fatal, because a self-suspend can
// end the routed request.
func (e *env) call(ref *ateapi.ObjectRef, path string, out any) (int, error) {
	resp, err := e.rc.Get(e.ctx, resources.ActorRef{Atespace: ref.Atespace, Name: ref.Name}, path)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(b, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decoding %q: %w", b, err)
		}
	}
	return resp.StatusCode, nil
}

type activationInfo struct {
	Activation  string `json:"activation"`
	ATEEndpoint string `json:"ateEndpoint"`
}

type suspendResult struct {
	Codes      []int  `json:"codes"`
	Activation string `json:"activation"`
	Error      string `json:"error"`
}

func (e *env) info(t *testing.T, ref *ateapi.ObjectRef) activationInfo {
	t.Helper()
	var info activationInfo
	if code, err := e.call(ref, "/activation", &info); err != nil || code != http.StatusOK {
		t.Fatalf("GET /activation: %d %v", code, err)
	}
	return info
}

func (e *env) selfSuspend(t *testing.T, ref *ateapi.ObjectRef, query string) (suspendResult, error) {
	t.Helper()
	var r suspendResult
	code, err := e.call(ref, "/selfsuspend?"+query, &r)
	if err == nil && code != http.StatusOK {
		err = fmt.Errorf("probe answered %d", code)
	}
	return r, err
}

func lastSnapshot(a *ateapi.Actor) string {
	snaps := a.GetStatus().GetSnapshots()
	if len(snaps) == 0 {
		return "none"
	}
	b, _ := json.Marshal(snaps[len(snaps)-1])
	return string(b)
}

// workerLogCount counts the worker's log lines about uid that contain substr.
func (e *env) workerLogCount(t *testing.T, w *ateapi.WorkerAssignment, uid, substr string) int {
	t.Helper()
	raw, err := e.clients.K8s.CoreV1().Pods(w.GetWorkerNamespace()).GetLogs(w.GetWorkerPod(), &corev1.PodLogOptions{Container: "worker"}).DoRaw(e.ctx)
	if err != nil {
		t.Logf("reading worker log: %v", err)
		return -1
	}
	n := 0
	for line := range strings.SplitSeq(string(raw), "\n") {
		if strings.Contains(line, uid) && strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// Sandbox 1 and 7: an actor suspends itself, async then sync, and sees its
// activation change on each wake. ATE_ENDPOINT is set at the cold boot.
func TestSelfSuspendAsyncThenSync(t *testing.T) {
	e := setup(t)
	ref := e.create(t, "selfsuspend-modes")
	a := e.resume(t, ref)
	info1 := e.info(t, ref)
	t.Logf("RESULT cold boot: activation=%q (assignment %q) ATE_ENDPOINT=%q", info1.Activation, a.GetStatus().GetWorkerAssignment().GetActorActivationUid(), info1.ATEEndpoint)
	if info1.Activation == "" || info1.ATEEndpoint != "http://169.254.17.1:8" {
		t.Errorf("cold boot: activation %q, ATE_ENDPOINT %q", info1.Activation, info1.ATEEndpoint)
	}

	for i, mode := range []string{"async", "sync"} {
		r, err := e.selfSuspend(t, ref, "mode="+mode)
		t.Logf("RESULT %s: answer=%v err=%v", mode, r.Codes, err)
		got, seen, ok := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
		t.Logf("RESULT %s: states=%v final=%v snapshot=%s", mode, seen, got.GetStatus().GetState(), lastSnapshot(got))
		if !ok || got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			t.Fatalf("%s self-suspend: actor ended %v (states %v)", mode, got.GetStatus().GetState(), seen)
		}
		a = e.resume(t, ref)
		info := e.info(t, ref)
		t.Logf("RESULT wake %d: activation=%q (assignment %q) ATE_ENDPOINT=%q", i+1, info.Activation, a.GetStatus().GetWorkerAssignment().GetActorActivationUid(), info.ATEEndpoint)
		if info.Activation == "" || info.Activation == info1.Activation {
			t.Errorf("wake %d: activation %q, want a new one (was %q)", i+1, info.Activation, info1.Activation)
		}
		info1 = info
	}
}

// Sandbox 2: two actors; only the caller suspends.
func TestSelfSuspendOnlyTheCaller(t *testing.T) {
	e := setup(t)
	a, b := e.create(t, "selfsuspend-caller"), e.create(t, "selfsuspend-bystander")
	wa := e.resume(t, a).GetStatus().GetWorkerAssignment()
	wb := e.resume(t, b).GetStatus().GetWorkerAssignment()
	r, err := e.selfSuspend(t, a, "")
	got, seen, _ := e.waitState(t, a, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	time.Sleep(5 * time.Second)
	other := e.get(t, b).GetStatus().GetState()
	t.Logf("RESULT two actors: same worker pod=%v caller answer=%v err=%v caller states=%v bystander=%v",
		wa.GetWorkerPod() == wb.GetWorkerPod(), r.Codes, err, seen, other)
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED || other != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("caller %v, bystander %v; want SUSPENDED, RUNNING", got.GetStatus().GetState(), other)
	}
}

// Extra case: the actor decides, another suspend freezes it, it wakes and
// sends the request it built before: 409, and it stays RUNNING.
func TestSelfSuspendAfterAFreezeIsRefused(t *testing.T) {
	e := setup(t)
	ref := e.create(t, "selfsuspend-stale")
	e.resume(t, ref)
	decided := e.info(t, ref).Activation
	if _, err := e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	e.resume(t, ref)
	now := e.info(t, ref).Activation
	r, err := e.selfSuspend(t, ref, "activation="+decided)
	time.Sleep(10 * time.Second)
	state := e.get(t, ref).GetStatus().GetState()
	t.Logf("RESULT stale activation: decided=%q now=%q answer=%v err=%v state after 10s=%v", decided, now, r.Codes, err, state)
	if len(r.Codes) != 1 || r.Codes[0] != http.StatusConflict || state != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("answer %v, state %v; want [409], RUNNING", r.Codes, state)
	}
	// What the endpoint refuses, while the actor runs.
	for _, q := range []string{"method=POST", "host=rebound.example:8", "method=OPTIONS"} {
		r, err := e.selfSuspend(t, ref, q+"&activation=none")
		t.Logf("RESULT refusal %s: answer=%v err=%v", q, r.Codes, err)
		if len(r.Codes) != 1 || (r.Codes[0] != http.StatusMethodNotAllowed && r.Codes[0] != http.StatusForbidden) {
			t.Errorf("%s: answer %v, want 405 or 403", q, r.Codes)
		}
	}
	if s := e.get(t, ref).GetStatus().GetState(); s != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("after refusals the actor is %v, want RUNNING", s)
	}
}

// Sandbox 7: 100 requests in a loop start one suspend.
func TestSelfSuspendFloodStartsOne(t *testing.T) {
	e := setup(t)
	ref := e.create(t, "selfsuspend-flood")
	a := e.resume(t, ref)
	r, err := e.selfSuspend(t, ref, "count=100")
	got, seen, _ := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	n202 := 0
	for _, c := range r.Codes {
		if c == http.StatusAccepted {
			n202++
		}
	}
	w := a.GetStatus().GetWorkerAssignment()
	uid := a.GetMetadata().GetUid()
	completed := e.workerLogCount(t, w, uid, "Self-suspend request completed")
	failed := e.workerLogCount(t, w, uid, "Self-suspend request failed")
	t.Logf("RESULT flood: answers=%d (202: %d) err=%v states=%v worker requests completed=%d failed=%d", len(r.Codes), n202, err, seen, completed, failed)
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED || completed+failed != 1 {
		t.Errorf("state %v, worker requests %d; want SUSPENDED, 1", got.GetStatus().GetState(), completed+failed)
	}
}

// The exit question: does exit 1 of the main process give CRASHED, while
// RUNNING and while a self-suspend is pending?
func TestExitWhileRunningAndWhileASuspendIsPending(t *testing.T) {
	e := setup(t)
	for _, tc := range []struct{ name, path string }{
		{"running", "/exit?code=1"},
		{"sync suspend pending", "/selfsuspend?mode=sync&exit=1"},
		{"async suspend pending", "/selfsuspend?mode=async&exit=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := e.create(t, "selfsuspend-exit-"+strings.ReplaceAll(tc.name, " ", "-"))
			e.resume(t, ref)
			code, err := e.call(ref, tc.path, nil)
			got, seen, ok := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_CRASHED, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
			t.Logf("RESULT exit 1 (%s): call=%d err=%v states=%v final=%v terminal=%v crash=%v", tc.name, code, err, seen, got.GetStatus().GetState(), ok, got.GetStatus().GetCrash())
		})
	}
}

// deletePods deletes the ate-system pods whose name starts with prefix.
func (e *env) deletePods(t *testing.T, prefix string) []string {
	t.Helper()
	pods, err := e.clients.K8s.CoreV1().Pods("ate-system").List(e.ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("listing ate-system pods: %v", err)
	}
	var names []string
	for _, p := range pods.Items {
		if strings.HasPrefix(p.Name, prefix) {
			if err := e.clients.K8s.CoreV1().Pods("ate-system").Delete(e.ctx, p.Name, metav1.DeleteOptions{}); err != nil {
				t.Logf("deleting %s: %v", p.Name, err)
				continue
			}
			names = append(names, p.Name)
		}
	}
	return names
}

// Sandbox 4: atelet, then ate-api, restarts while a synchronous self-suspend
// is in flight. A repeated suspend finishes one left SUSPENDING.
func TestSelfSuspendWhileAControlPlaneHopRestarts(t *testing.T) {
	e := setup(t)
	for _, prefix := range []string{"atelet", "ateapi", "ate-api"} {
		t.Run(prefix, func(t *testing.T) {
			ref := e.create(t, "selfsuspend-restart-"+prefix)
			e.resume(t, ref)
			r, err := e.selfSuspend(t, ref, "mode=sync")
			deleted := e.deletePods(t, prefix)
			if len(deleted) == 0 {
				t.Skipf("no ate-system pod named %s*", prefix)
			}
			got, seen, ok := e.waitState(t, ref, 4*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
			t.Logf("RESULT restart %s (%v): answer=%v err=%v states=%v final=%v terminal=%v snapshot=%s crash=%v", prefix, deleted, r.Codes, err, seen, got.GetStatus().GetState(), ok, lastSnapshot(got), got.GetStatus().GetCrash())
			if got.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDING {
				_, err := e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref})
				again, seen2, _ := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
				t.Logf("RESULT restart %s repeat suspend: err=%v states=%v final=%v", prefix, err, seen2, again.GetStatus().GetState())
			}
		})
	}
}

// Sandbox 1, second half: a synchronous self-suspend leaves a durable snapshot
// that restores after the first worker pod is deleted.
func TestSyncSelfSuspendRestoresAfterTheWorkerIsGone(t *testing.T) {
	e := setup(t)
	ref := e.create(t, "selfsuspend-durable")
	first := e.resume(t, ref).GetStatus().GetWorkerAssignment()
	r, err := e.selfSuspend(t, ref, "mode=sync")
	got, seen, _ := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("sync self-suspend ended %v (states %v, answer %v %v)", got.GetStatus().GetState(), seen, r.Codes, err)
	}
	if err := e.clients.K8s.CoreV1().Pods(first.GetWorkerNamespace()).Delete(e.ctx, first.GetWorkerPod(), metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting worker pod %s: %v", first.GetWorkerPod(), err)
	}
	time.Sleep(15 * time.Second)
	a := e.resume(t, ref)
	second := a.GetStatus().GetWorkerAssignment()
	info := e.info(t, ref)
	t.Logf("RESULT durable restore: snapshot=%s first pod=%s second pod=%s state=%v activation=%q", lastSnapshot(got), first.GetWorkerPod(), second.GetWorkerPod(), a.GetStatus().GetState(), info.Activation)
	if second.GetWorkerPod() == first.GetWorkerPod() || a.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("restore on %s (first %s), state %v; want another pod, RUNNING", second.GetWorkerPod(), first.GetWorkerPod(), a.GetStatus().GetState())
	}
}
