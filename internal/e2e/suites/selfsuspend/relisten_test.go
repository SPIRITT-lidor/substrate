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
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
)

// #7788 sandbox: can the actor app itself drop an unread old request? Before
// the PUT suspend the app closes its gate (no accept, no read). At the wakeup
// probe with a NEW Activation-Id it closes its request listener and every old
// connection, listens afresh on the same port, opens the gate, then answers
// the probe. Cold-booted actor, first suspend, fresh actor per run.
//
// Variants: relisten (the above), control (no relisten: the test opens the
// gate after the wake, as before), keepaccept (the app opens its gate as soon
// as it sees it was restored, before any probe; relisten is armed too).
func TestUnreadRelisten(t *testing.T) {
	e := setup(t)
	for _, v := range []struct {
		name string
		runs int
		arm  string
	}{
		{"relisten", envInt("E2E_RELISTEN_RUNS", 22), "&relisten=1"},
		{"control", envInt("E2E_CONTROL_RUNS", 10), ""},
		{"keepaccept", envInt("E2E_KEEPACCEPT_RUNS", 10), "&relisten=1&autoreopen=1"},
	} {
		t.Run(v.name, func(t *testing.T) {
			for _, tc := range []struct{ name, hold string }{
				{"a-accept-queue", "accept=0&read=1"},
				{"b-accepted-unread", "accept=1&read=0"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					for i := 1; i <= v.runs; i++ {
						e.relistenRun(t, v.name, v.arm, tc.name, tc.hold, i)
					}
				})
			}
		})
	}
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil && n > 0 {
		return n
	}
	return def
}

func (e *env) relistenRun(t *testing.T, variant, arm, cname, hold string, i int) {
	t.Helper()
	ref := e.create(t, fmt.Sprintf("rl-%s-%s-%d", variant[:2], cname[:1], i))
	defer func() {
		_, _ = e.clients.SubstrateAPI.DeleteActor(e.ctx, &ateapi.DeleteActorRequest{Actor: ref})
	}()
	a := e.resume(t, ref)
	proof, restore := e.startProof(t, a)
	if restore {
		t.Errorf("SUMMARY %s %s run %d: SKIP first start is a restore, want a cold boot: %s", variant, cname, i, proof)
		return
	}
	e.gate(t, ref, "accept=1&read=1&reset=1&relisten=0&autoreopen=0")
	e.gate(t, ref, hold)
	id := fmt.Sprintf("X-%s-%s-%d", variant, cname, i)
	n1, n2 := nonce(), nonce()
	old, err := e.send(t, ref, id, n1)
	if err != nil {
		t.Errorf("SUMMARY %s %s run %d: FAIL first send: %v", variant, cname, i, err)
		return
	}
	defer old.conn.Close()
	time.Sleep(2 * time.Second)
	before := e.gate(t, ref, "")
	// The app closes its gate before the PUT suspend (and arms the variant).
	e.gate(t, ref, "accept=0&read=0"+arm)

	tSusp := time.Now()
	r, serr := e.selfSuspend(t, ref, "mode=async")
	got, seen, _ := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	tSuspended := time.Since(tSusp).Round(100 * time.Millisecond)
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("SUMMARY %s %s run %d: FAIL suspend ended %v states=%v answer=%v err=%v", variant, cname, i, got.GetStatus().GetState(), seen, r.Codes, serr)
		return
	}
	atSuspended := old.peek()

	tRep := time.Now()
	rep, rerr := e.send(t, ref, id, n2)
	wokeBy := "repeat"
	_, wseen, woke := e.waitState(t, ref, 45*time.Second, ateapi.ActorState_ACTOR_STATE_RUNNING, ateapi.ActorState_ACTOR_STATE_CRASHED)
	toRunning := time.Since(tRep).Round(100 * time.Millisecond)
	if !woke {
		wokeBy = "ResumeActor (repeat did not wake in 45s)"
		e.resume(t, ref)
	}
	if rep != nil {
		defer rep.conn.Close()
	}
	repAtRunning := "send failed"
	if rep != nil {
		repAtRunning = rep.peek()
	}
	afterWake := e.gate(t, ref, "")
	// Control: nothing in the app opens the gate; the test does, as before.
	e.gate(t, ref, "accept=1&read=1")
	time.Sleep(5 * time.Second)
	oldRes := old.wait(15 * time.Second)
	repRes := "send failed: " + fmt.Sprint(rerr)
	if rep != nil {
		repRes = rep.wait(15 * time.Second)
	}
	final := e.gate(t, ref, "")

	var order []string
	ranX, ranOld, ranRep, accepts := 0, 0, 0, 0
	probeSeq, oldSeq := int64(-1), int64(-1)
	var probeAt, repAt, relistenMsg string
	for _, ev := range final.Events {
		switch ev.Kind {
		case "accept":
			accepts++
		case "run":
			if ev.ID != id {
				continue
			}
			ranX++
			tag := "old"
			switch ev.Nonce {
			case n1:
				ranOld++
				if oldSeq < 0 {
					oldSeq = ev.Seq
				}
			case n2:
				tag = "repeat"
				ranRep++
				repAt = ev.At
			default:
				tag = "other:" + ev.Nonce
			}
			order = append(order, fmt.Sprintf("%d:%s", ev.Seq, tag))
		case "probe":
			if probeSeq < 0 {
				// The first probe after the reset is the wake's probe (the
				// cold boot's probe came before the reset).
				probeSeq, probeAt = ev.Seq, ev.At
			}
			order = append(order, fmt.Sprintf("%d:probe", ev.Seq))
		case "relisten":
			relistenMsg = ev.Err
			order = append(order, fmt.Sprintf("%d:relisten", ev.Seq))
		case "restored", "reopen", "readerr", "accept-on-old-listener":
			order = append(order, fmt.Sprintf("%d:%s(%s)", ev.Seq, ev.Kind, ev.Err))
		}
	}
	oldBeforeProbe := oldSeq >= 0 && (probeSeq < 0 || oldSeq < probeSeq)
	probeToRepeat := "-"
	if pa, err1 := time.Parse(time.RFC3339Nano, probeAt); err1 == nil {
		if ra, err2 := time.Parse(time.RFC3339Nano, repAt); err2 == nil {
			probeToRepeat = ra.Sub(pa).Round(time.Millisecond).String()
		}
	}
	repeatLost := ranRep == 0 || !strings.HasPrefix(repRes, "HTTP 200")
	beforeKinds := []string{}
	for _, ev := range before.Events {
		beforeKinds = append(beforeKinds, ev.Kind)
	}
	afterKinds := []string{}
	for _, ev := range afterWake.Events {
		afterKinds = append(afterKinds, ev.Kind)
	}
	t.Logf("RESULT relisten %s %s run %d: X=%s n1=%s n2=%s cold=%s | PUT suspend at %s, repeat sent at %s | before suspend events=%v | suspend answer=%v states=%v suspended after %v, old at SUSPENDED=%s | wake by %s states=%v repeat->RUNNING %v, repeat at RUNNING=%s, events at wake=%v | order=%v accepts=%d | relisten: %s | probe->repeat run %s | old conn got: %s | repeat got: %s",
		variant, cname, i, id, n1, n2, proof, tSusp.UTC().Format(time.RFC3339Nano), tRep.UTC().Format(time.RFC3339Nano), beforeKinds, r.Codes, seen, tSuspended, atSuspended, wokeBy, wseen, toRunning, repAtRunning, afterKinds, order, accepts, relistenMsg, probeToRepeat, oldRes, repRes)
	t.Logf("SUMMARY %s %s run %d: xRan=%d oldRan=%d repeatRan=%d oldBeforeProbe=%v repeatLost=%v wokeBy=%q toRunning=%v probeToRepeat=%s relisten=%q repeatGot=%q",
		variant, cname, i, ranX, ranOld, ranRep, oldBeforeProbe, repeatLost, wokeBy, toRunning, probeToRepeat, relistenMsg, repRes)
}
