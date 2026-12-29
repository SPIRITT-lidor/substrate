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
	"os"
	"strconv"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
)

// repeats is E2E_REPEAT, or def.
func repeats(def int) int {
	if n, err := strconv.Atoi(os.Getenv("E2E_REPEAT")); err == nil && n > 0 {
		return n
	}
	return def
}

// setupGolden is setup with the template's golden snapshot on: every actor's
// first start is a restore from it, as for most PROD actors.
func setupGolden(t *testing.T) *env {
	t.Helper()
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	atespace, tmpl := e2e.DeployProbe(t, "selfsuspend-golden")
	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	t.Cleanup(func() { rc.Close() })
	return &env{ctx: ctx, clients: e2e.GetClients(), rc: rc, tmpl: tmpl, atesp: atespace}
}

// startProof says, from Substrate's own state, how the actor's first
// activation started: the worker's lifecycle log for its uid ("Actor
// restored" vs "Actor started"), the snapshots in its status (a TAG-owned one
// is the golden it was restored from) and the template's golden tag.
func (e *env) startProof(t *testing.T, a *ateapi.Actor) (string, bool) {
	t.Helper()
	w := a.GetStatus().GetWorkerAssignment()
	uid := a.GetMetadata().GetUid()
	restored := e.workerLogCount(t, w, uid, "Actor restored")
	started := e.workerLogCount(t, w, uid, "Actor started")
	var snaps []string
	tagOwned := 0
	for _, s := range a.GetStatus().GetSnapshots() {
		if s.GetOwner() == ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG {
			tagOwned++
		}
		snaps = append(snaps, fmt.Sprintf("%s/gen%d/%.8s", strings.TrimPrefix(s.GetOwner().String(), "SNAPSHOT_OWNER_"), s.GetGeneration(), s.GetUuid()))
	}
	golden := "?"
	if tmpl, err := e.clients.SubstrateAPI.GetActorTemplate(e.ctx, &ateapi.GetActorTemplateRequest{ActorTemplate: e2e.TemplateRef(e.tmpl)}); err == nil {
		golden = tmpl.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag().GetName()
	}
	isRestore := restored >= 1 && started == 0
	return fmt.Sprintf("worker log for uid: restored=%d started=%d; status.snapshots=%v; template golden tag=%q", restored, started, snaps, golden), isRestore && tagOwned >= 1
}

// unreadTwoSuspends runs case (a) and (b) on a fresh actor per run: the
// first self-suspend of the actor's life, then the second.
func unreadTwoSuspends(t *testing.T, e *env, start, mode string) {
	runs := repeats(10)
	for _, tc := range []struct{ name, hold string }{
		{"a-accept-queue", "accept=0&read=1"},
		{"b-accepted-unread", "accept=1&read=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for i := 1; i <= runs; i++ {
				ref := e.create(t, fmt.Sprintf("u-%s-%s-%s-%d", start[:1], mode[:1], tc.name[:1], i))
				a := e.resume(t, ref)
				proof, restore := e.startProof(t, a)
				t.Logf("RESULT start %s %s %s run %d: restore-from-golden=%v %s", start, mode, tc.name, i, restore, proof)
				if start == "golden" && !restore {
					t.Errorf("run %d: first start is not a golden restore: %s", i, proof)
				}
				if start == "cold" && restore {
					t.Errorf("run %d: first start is a restore, want a cold boot: %s", i, proof)
				}
				e.unreadRun(t, ref, fmt.Sprintf("%s-%s-%s-suspend1", tc.name, start, mode), tc.hold, mode, i)
				e.unreadRun(t, ref, fmt.Sprintf("%s-%s-%s-suspend2", tc.name, start, mode), tc.hold, mode, i)
				_, _ = e2e.RetryAborted(t, e.ctx, e.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{Actor: ref})
				_, _ = e.clients.SubstrateAPI.DeleteActor(e.ctx, &ateapi.DeleteActorRequest{Actor: ref})
			}
		})
	}
}

// Item 1: the actor's first start is a restore from the template's golden
// snapshot; async self-suspend, first and second.
func TestUnreadGoldenAsync(t *testing.T) {
	unreadTwoSuspends(t, setupGolden(t), "golden", "async")
}

// Item 2: synchronous self-suspend, golden start.
func TestUnreadGoldenSync(t *testing.T) {
	unreadTwoSuspends(t, setupGolden(t), "golden", "sync")
}

// Item 2: synchronous self-suspend, cold boot.
func TestUnreadColdSync(t *testing.T) {
	unreadTwoSuspends(t, setup(t), "cold", "sync")
}

// Control for item 1: async self-suspend, cold boot, same flow.
func TestUnreadColdAsync(t *testing.T) {
	unreadTwoSuspends(t, setup(t), "cold", "async")
}
