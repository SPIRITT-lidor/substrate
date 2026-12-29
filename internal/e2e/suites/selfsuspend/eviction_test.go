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
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
)

// logTail keeps the last worker log it could read until the pod is gone.
type logTail struct {
	mu   sync.Mutex
	last string
	stop context.CancelFunc
	done chan struct{}
}

func (e *env) tailWorker(w *ateapi.WorkerAssignment) *logTail {
	ctx, cancel := context.WithCancel(e.ctx)
	lt := &logTail{stop: cancel, done: make(chan struct{})}
	go func() {
		defer close(lt.done)
		for ctx.Err() == nil {
			raw, err := e.clients.K8s.CoreV1().Pods(w.GetWorkerNamespace()).GetLogs(w.GetWorkerPod(), &corev1.PodLogOptions{Container: "worker"}).DoRaw(ctx)
			if err == nil {
				lt.mu.Lock()
				lt.last = string(raw)
				lt.mu.Unlock()
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
	return lt
}

func (lt *logTail) lines(t *testing.T, uid string) []string {
	lt.stop()
	<-lt.done
	lt.mu.Lock()
	defer lt.mu.Unlock()
	var out []string
	for line := range strings.SplitSeq(lt.last, "\n") {
		if strings.Contains(line, "graceful shutdown") || strings.Contains(line, "Shutting down") || strings.Contains(line, "Giving up") ||
			strings.Contains(line, "elf-suspend") || strings.Contains(line, "SIGTERM") || strings.Contains(line, "SANDBOX") ||
			strings.Contains(line, `"msg":"Actor`) || strings.Contains(line, "draining") ||
			(strings.Contains(line, uid) && (strings.Contains(line, "Handle RPC") || strings.Contains(line, "rror"))) {
			if len(line) > 400 {
				line = line[:400]
			}
			out = append(out, line)
		}
	}
	if len(out) > 25 {
		out = out[len(out)-25:]
	}
	return out
}

// Item 3: SIGTERM to the worker pod (pod delete, graceful) while its actor
// self-suspends synchronously, and a self-suspend that arrives after SIGTERM.
func TestSelfSuspendAndEviction(t *testing.T) {
	e := setup(t)
	for _, tc := range []struct {
		name, arm, query string
	}{
		// The self-suspend's checkpoint starts before SIGTERM.
		{"sigterm-during-sync-self-suspend", "", "mode=sync"},
		// The actor self-suspends (sync) when it gets SIGTERM.
		{"actor-self-suspends-at-sigterm", "sync", ""},
		// 202, then SIGTERM, then the worker's delayed call (sandbox hook, 3 s).
		{"sigterm-before-the-worker-call", "ignore", "mode=sync&delay=3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 1; i <= repeats(1); i++ {
				e.evictOnce(t, tc.name, tc.arm, tc.query, i)
			}
		})
	}
}

func (e *env) evictOnce(t *testing.T, name, arm, query string, i int) {
	tc := struct{ name, arm, query string }{name, arm, query}
	{
		{
			ref := e.create(t, fmt.Sprintf("evict-%s-%s-%d", strings.SplitN(tc.name, "-", 2)[0], tc.arm, i))
			a := e.resume(t, ref)
			w := a.GetStatus().GetWorkerAssignment()
			uid := a.GetMetadata().GetUid()
			e.info(t, ref) // the probe has seen its activation
			if tc.arm != "" {
				if code, err := e.call(ref, "/onsigterm?mode="+tc.arm, nil); err != nil || code != http.StatusOK {
					t.Errorf("RESULT eviction %s run %d: arming SIGTERM: %d %v", tc.name, i, code, err)
					return
				}
			}
			lt := e.tailWorker(w)
			time.Sleep(time.Second)
			var r suspendResult
			var err error
			start := time.Now()
			if tc.query != "" {
				r, err = e.selfSuspend(t, ref, tc.query)
			}
			if derr := e.clients.K8s.CoreV1().Pods(w.GetWorkerNamespace()).Delete(e.ctx, w.GetWorkerPod(), metav1.DeleteOptions{}); derr != nil {
				t.Errorf("deleting worker pod: %v", derr)
			}
			tDel := time.Now()
			got, seen, ok := e.waitState(t, ref, 5*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
			t.Logf("RESULT eviction %s run %d: pod=%s answer=%v err=%v delete at +%v states=%v final=%v terminal=%v after %v snapshot=%s crash=%v",
				tc.name, i, w.GetWorkerPod(), r.Codes, err, tDel.Sub(start).Round(10*time.Millisecond), seen, got.GetStatus().GetState(), ok,
				time.Since(start).Round(time.Second), lastSnapshot(got), got.GetStatus().GetCrash())
			for _, l := range lt.lines(t, uid) {
				t.Logf("RESULT eviction %s run %d worker log: %s", tc.name, i, l)
			}
			if got.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDED {
				time.Sleep(15 * time.Second)
				b := e.resume(t, ref)
				info, ierr := e.call(ref, "/activation", nil)
				_, _ = e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref})
				t.Logf("RESULT eviction %s run %d resume: state=%v pod=%s (first %s) call=%d %v", tc.name, i, b.GetStatus().GetState(), b.GetStatus().GetWorkerAssignment().GetWorkerPod(), w.GetWorkerPod(), info, ierr)
			}
		}
	}
}

// Item 4: the worker's call is delayed (sandbox hook) while an API suspend
// and a resume start a new activation; the late call names the old one.
func TestStaleGuardWithADelayedWorkerCall(t *testing.T) {
	e := setup(t)
	ref := e.create(t, "stale-delayed")
	a := e.resume(t, ref)
	w := a.GetStatus().GetWorkerAssignment()
	uid := a.GetMetadata().GetUid()
	old := e.info(t, ref).Activation
	start := time.Now()
	r, err := e.selfSuspend(t, ref, "mode=sync&delay=90")
	// Suspend and resume until the new activation lands on the first pod, so
	// the late call reaches the activation check, not the hosting check.
	var b *ateapi.Actor
	var seen1 []string
	tries := 0
	for tries < 12 && time.Since(start) < 75*time.Second {
		tries++
		if _, serr := e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref}); serr != nil {
			t.Fatalf("SuspendActor: %v", serr)
		}
		_, seen1, _ = e.waitState(t, ref, 2*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
		b = e.resume(t, ref)
		if b.GetStatus().GetWorkerAssignment().GetWorkerPod() == w.GetWorkerPod() {
			break
		}
	}
	now := e.info(t, ref).Activation
	resumedAt := time.Since(start).Round(time.Second)
	t.Logf("RESULT stale delayed call: same pod after %d suspend/resume cycles: %v", tries, b.GetStatus().GetWorkerAssignment().GetWorkerPod() == w.GetWorkerPod())
	for time.Since(start) < 100*time.Second {
		time.Sleep(time.Second)
	}
	var states []string
	for range 20 {
		s := e.get(t, ref).GetStatus().GetState().String()
		if len(states) == 0 || states[len(states)-1] != s {
			states = append(states, s)
		}
		time.Sleep(time.Second)
	}
	failed := e.workerLogCount(t, w, uid, "Self-suspend request failed")
	completed := e.workerLogCount(t, w, uid, "Self-suspend request completed")
	t.Logf("RESULT stale delayed call: answer=%v err=%v api suspend states=%v resumed after %v old=%q new=%q (pod %s, first %s) states 100-120s after the 202=%v worker log failed=%d completed=%d",
		r.Codes, err, seen1, resumedAt, old, now, b.GetStatus().GetWorkerAssignment().GetWorkerPod(), w.GetWorkerPod(), states, failed, completed)
	raw, lerr := e.clients.K8s.CoreV1().Pods(w.GetWorkerNamespace()).GetLogs(w.GetWorkerPod(), &corev1.PodLogOptions{Container: "worker"}).DoRaw(e.ctx)
	if lerr == nil {
		for line := range strings.SplitSeq(string(raw), "\n") {
			if strings.Contains(line, uid) && (strings.Contains(line, "elf-suspend") || strings.Contains(line, "SANDBOX")) {
				t.Logf("RESULT stale delayed call worker log: %.400s", line)
			}
		}
	}
	if len(states) != 1 || states[0] != ateapi.ActorState_ACTOR_STATE_RUNNING.String() || len(r.Codes) != 1 || r.Codes[0] != http.StatusAccepted {
		t.Errorf("states %v answer %v; want RUNNING only, [202]", states, r.Codes)
	}
}
