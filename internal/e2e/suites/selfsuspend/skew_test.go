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
	"net/http"
	"os"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
)

// Item 4, version skew: the lane deploys one or two components from the tree
// without the self-suspend patch (E2E_SKEW names which). The actor asks to
// suspend itself, async then sync; the test records what it saw and whether
// it stays RUNNING and serving, then checks that the ordinary API suspend and
// resume still work.
func TestSkew(t *testing.T) {
	skew := os.Getenv("E2E_SKEW")
	e := setup(t)
	ref := e.create(t, "skew")
	a := e.resume(t, ref)
	info := e.info(t, ref)
	t.Logf("RESULT skew %s: start activation=%q (assignment %q) ATE_ENDPOINT=%q", skew, info.Activation, a.GetStatus().GetWorkerAssignment().GetActorActivationUid(), info.ATEEndpoint)
	for _, mode := range []string{"async", "sync"} {
		r, err := e.selfSuspend(t, ref, "mode="+mode)
		got, seen, _ := e.waitState(t, ref, 90*time.Second, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
		code, cerr := e.call(ref, "/activation", nil)
		t.Logf("RESULT skew %s %s: answer=%v probe error=%q err=%v states in 90s=%v final=%v snapshot=%s crash=%v; actor serving after: GET /activation=%d %v",
			skew, mode, r.Codes, r.Error, err, seen, got.GetStatus().GetState(), lastSnapshot(got), got.GetStatus().GetCrash(), code, cerr)
		if got.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			e.resume(t, ref)
		}
	}
	// A stale Activation-Id, while the actor runs.
	r, err := e.selfSuspend(t, ref, "activation=stale-activation-id")
	time.Sleep(10 * time.Second)
	t.Logf("RESULT skew %s stale id: answer=%v probe error=%q err=%v state after 10s=%v", skew, r.Codes, r.Error, err, e.get(t, ref).GetStatus().GetState())
	// The ordinary lifecycle still works.
	_, serr := e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref})
	got, seen, _ := e.waitState(t, ref, 2*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	b := e.resume(t, ref)
	code, cerr := e.call(ref, "/activation", nil)
	t.Logf("RESULT skew %s API suspend/resume: suspend err=%v states=%v final=%v; resume state=%v; GET /activation=%d %v", skew, serr, seen, got.GetStatus().GetState(), b.GetStatus().GetState(), code, cerr)
	if code != http.StatusOK {
		t.Errorf("actor not serving after API suspend/resume: %d %v", code, cerr)
	}
}
