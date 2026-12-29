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
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/resources"
)

const gatedPort = 9099

type gateEvent struct {
	Seq    int64  `json:"seq"`
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Nonce  string `json:"nonce"`
	Remote string `json:"remote"`
	At     string `json:"at"`
	Err    string `json:"err"`
}

type gateState struct {
	Accept bool        `json:"accept"`
	Read   bool        `json:"read"`
	Events []gateEvent `json:"events"`
}

func (e *env) gate(t *testing.T, ref *ateapi.ObjectRef, query string) gateState {
	t.Helper()
	var g gateState
	if code, err := e.call(ref, "/gate?"+query, &g); err != nil || code != http.StatusOK {
		t.Fatalf("GET /gate?%s: %d %v", query, code, err)
	}
	return g
}

func nonce() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// sent is one write sent through a CONNECT tunnel to the gated port; done
// gets what the sender saw on that connection.
type sent struct {
	conn    net.Conn
	started time.Time
	done    chan string
}

func (e *env) send(t *testing.T, ref *ateapi.ObjectRef, id, n string) (*sent, error) {
	aref := resources.ActorRef{Atespace: ref.Atespace, Name: ref.Name}
	ctx, cancel := context.WithTimeout(e.ctx, 2*time.Minute)
	defer cancel()
	conn, err := e.rc.Connect(ctx, aref, gatedPort)
	if err != nil {
		return nil, err
	}
	body := `{"write":"` + id + `"}`
	if _, err := fmt.Fprintf(conn, "POST /write?id=%s&nonce=%s HTTP/1.1\r\nHost: %s\r\n%s: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		id, n, ref.Name, atenet.TargetActorHeader, aref.String(), len(body), body); err != nil {
		conn.Close()
		return nil, fmt.Errorf("writing: %w", err)
	}
	s := &sent{conn: conn, started: time.Now(), done: make(chan string, 1)}
	go func() {
		_ = conn.SetReadDeadline(time.Now().Add(6 * time.Minute))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		at := time.Since(s.started).Round(100 * time.Millisecond)
		if err != nil {
			s.done <- fmt.Sprintf("error after %v: %v", at, err)
			return
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		s.done <- fmt.Sprintf("HTTP %d %q after %v", resp.StatusCode, b, at)
	}()
	return s, nil
}

// peek returns what the sender saw so far, or "open".
func (s *sent) peek() string {
	select {
	case r := <-s.done:
		s.done <- r
		return r
	default:
		return "open"
	}
}

func (s *sent) wait(d time.Duration) string {
	select {
	case r := <-s.done:
		s.done <- r
		return r
	case <-time.After(d):
		return "open after wait"
	}
}

// Added 12:30Z: an unread request in the accept queue (a) or in an accepted,
// unread connection (b) at a self-suspend. The sender repeats X with a new
// nonce after it sees the suspend; the repeat wakes the actor (or, failing
// that, a ResumeActor), then the actor accepts and reads again. Each run logs
// how often X ran, in which order, and what each connection returned.
func TestUnreadRequestAcrossSelfSuspend(t *testing.T) {
	e := setup(t)
	runs := 10
	for _, tc := range []struct{ name, hold string }{
		{"a-accept-queue", "accept=0&read=1"},
		{"b-accepted-unread", "accept=1&read=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ref := e.create(t, "unread-"+tc.name[:1])
			e.resume(t, ref)
			for i := 1; i <= runs; i++ {
				e.unreadRun(t, ref, tc.name, tc.hold, "async", i)
			}
			// The first run on each actor differed: repeat with a freshly
			// booted actor per run.
			for i := 1; i <= runs; i++ {
				fresh := e.create(t, fmt.Sprintf("unread-%s-fresh-%d", tc.name[:1], i))
				e.resume(t, fresh)
				e.unreadRun(t, fresh, tc.name+"-fresh", tc.hold, "async", i)
				_, _ = e.clients.SubstrateAPI.DeleteActor(e.ctx, &ateapi.DeleteActorRequest{Actor: fresh})
			}
		})
	}
}

func (e *env) unreadRun(t *testing.T, ref *ateapi.ObjectRef, cname, hold, mode string, i int) {
	t.Helper()
	if s := e.get(t, ref).GetStatus().GetState(); s != ateapi.ActorState_ACTOR_STATE_RUNNING {
		e.resume(t, ref)
	}
	e.gate(t, ref, "accept=1&read=1&reset=1")
	e.gate(t, ref, hold)
	id := fmt.Sprintf("X-%s-%d", cname, i)
	n1, n2 := nonce(), nonce()
	old, err := e.send(t, ref, id, n1)
	if err != nil {
		t.Errorf("RESULT unread %s run %d: first send failed: %v", cname, i, err)
		return
	}
	defer old.conn.Close()
	time.Sleep(2 * time.Second)
	before := e.gate(t, ref, "")
	beforeSusp := old.peek()

	tSusp := time.Now()
	r, serr := e.selfSuspend(t, ref, "mode="+mode)
	got, seen, _ := e.waitState(t, ref, 3*time.Minute, ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_CRASHED)
	tSuspended := time.Since(tSusp).Round(100 * time.Millisecond)
	atSuspended := old.peek()
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("RESULT unread %s run %d: suspend ended %v states=%v answer=%v err=%v", cname, i, got.GetStatus().GetState(), seen, r.Codes, serr)
		return
	}

	// The sender repeats X; that should wake the actor.
	rep, rerr := e.send(t, ref, id, n2)
	wokeBy := "repeat"
	_, wseen, woke := e.waitState(t, ref, 45*time.Second, ateapi.ActorState_ACTOR_STATE_RUNNING, ateapi.ActorState_ACTOR_STATE_CRASHED)
	if !woke {
		wokeBy = "ResumeActor (repeat did not wake in 45s)"
		e.resume(t, ref)
	}
	if rep != nil {
		defer rep.conn.Close()
	}
	afterWake := e.gate(t, ref, "")
	opened := e.gate(t, ref, "accept=1&read=1")
	_ = opened
	time.Sleep(5 * time.Second)
	oldRes := old.wait(15 * time.Second)
	repRes := "send failed: " + fmt.Sprint(rerr)
	if rep != nil {
		repRes = rep.wait(15 * time.Second)
	}
	final := e.gate(t, ref, "")

	var order []string
	ranX, accepts := 0, 0
	for _, ev := range final.Events {
		switch ev.Kind {
		case "accept":
			accepts++
		case "run":
			if ev.ID == id {
				ranX++
				tag := "old"
				if ev.Nonce == n2 {
					tag = "repeat"
				} else if ev.Nonce != n1 {
					tag = "other:" + ev.Nonce
				}
				order = append(order, fmt.Sprintf("%d:%s", ev.Seq, tag))
			}
		case "readerr":
			order = append(order, fmt.Sprintf("%d:readerr(%s)", ev.Seq, ev.Err))
		}
	}
	beforeKinds := []string{}
	for _, ev := range before.Events {
		beforeKinds = append(beforeKinds, ev.Kind)
	}
	afterKinds := []string{}
	for _, ev := range afterWake.Events {
		afterKinds = append(afterKinds, ev.Kind)
	}
	t.Logf("RESULT unread %s run %d: X=%s n1=%s n2=%s | before suspend events=%v old=%s | suspend answer=%v states=%v suspended after %v, old at SUSPENDED=%s | wake by %s wake states=%v events at wake=%v | X ran %d times order=%v accepts=%d | old conn got: %s | repeat got: %s",
		cname, i, id, n1, n2, beforeKinds, beforeSusp, r.Codes, seen, tSuspended, atSuspended, wokeBy, wseen, afterKinds, ranX, order, accepts, oldRes, repRes)
	if strings.HasPrefix(cname, "a") && len(before.Events) != 0 {
		t.Logf("RESULT unread %s run %d: NOTE accept happened while accept() was off: %v", cname, i, before.Events)
	}
}
