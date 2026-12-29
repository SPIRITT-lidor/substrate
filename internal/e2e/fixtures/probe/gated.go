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
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// gatedPort is a second listener whose accept() and read() the #7788 sandbox
// switches off, so that a request can sit unread in the accept queue
// (accept off) or in an accepted connection (read off) across a suspend.
const gatedPort = 9099

var (
	gateAccept atomic.Bool
	gateRead   atomic.Bool
	gateLn     *net.TCPListener // guarded by gateMu
	gateConns  = map[net.Conn]struct{}{}
	gateMu     sync.Mutex
	gateEvents []gateEvent
	gateSeq    atomic.Int64

	// relistenArmed: at the first wakeup probe whose Activation-Id differs
	// from relistenFrom, close the listener and every open connection,
	// listen afresh on the same port, open the gate, then answer the probe.
	relistenArmed atomic.Bool
	relistenFrom  atomic.Value
	// autoReopen: open the gate as soon as the process sees a wall-clock
	// jump (it was restored), before any wakeup probe: a process that never
	// closed its gate.
	autoReopen atomic.Bool
	// lastProbeActivation is the Activation-Id of the last logged probe.
	lastProbeActivation atomic.Value
)

type gateEvent struct {
	Seq    int64  `json:"seq"`
	Kind   string `json:"kind"` // accept, run, readerr, probe, relisten, restored, reopen
	ID     string `json:"id,omitempty"`
	Nonce  string `json:"nonce,omitempty"`
	Remote string `json:"remote,omitempty"`
	At     string `json:"at"`
	Err    string `json:"err,omitempty"`
}

func gateLog(ev gateEvent) {
	ev.Seq = gateSeq.Add(1)
	ev.At = time.Now().UTC().Format(time.RFC3339Nano)
	gateMu.Lock()
	gateEvents = append(gateEvents, ev)
	gateMu.Unlock()
	b, _ := json.Marshal(ev)
	log.Printf("probe gated: %s", b)
}

func startGated() {
	gateAccept.Store(true)
	gateRead.Store(true)
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{Port: gatedPort})
	if err != nil {
		log.Printf("probe: gated listener: %v", err)
		return
	}
	gateMu.Lock()
	gateLn = ln
	gateMu.Unlock()
	go acceptGated(ln)
	go watchRestore()
}

func currentGateLn() *net.TCPListener {
	gateMu.Lock()
	defer gateMu.Unlock()
	return gateLn
}

func acceptGated(ln *net.TCPListener) {
	for {
		for !gateAccept.Load() {
			time.Sleep(20 * time.Millisecond)
		}
		c, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// The deadline that /gate sets to stop accept() lands here.
			time.Sleep(20 * time.Millisecond)
			continue
		}
		gateMu.Lock()
		if gateLn != ln {
			// Accepted on a listener that relisten has just replaced.
			gateMu.Unlock()
			gateLog(gateEvent{Kind: "accept-on-old-listener", Remote: c.RemoteAddr().String()})
			c.Close()
			return
		}
		gateConns[c] = struct{}{}
		gateMu.Unlock()
		gateLog(gateEvent{Kind: "accept", Remote: c.RemoteAddr().String()})
		go serveGated(c)
	}
}

// watchRestore logs a wall-clock jump of more than 150ms in a 10ms tick, which is how the process sees that
// it was restored, and with autoReopen opens the gate at once.
func watchRestore() {
	prev := time.Now().Round(0)
	for {
		time.Sleep(10 * time.Millisecond)
		now := time.Now().Round(0)
		if gap := now.Sub(prev); gap > 150*time.Millisecond {
			gateLog(gateEvent{Kind: "restored", Err: fmt.Sprintf("wall-clock jump %v", gap.Round(time.Millisecond))})
			if autoReopen.Load() {
				openGate()
				gateLog(gateEvent{Kind: "reopen", Err: "gate opened at restore, before any probe"})
			}
		}
		prev = now
	}
}

func openGate() {
	gateRead.Store(true)
	gateAccept.Store(true)
	if ln := currentGateLn(); ln != nil {
		_ = ln.SetDeadline(time.Time{})
	}
}

// onWakeupProbe runs before the wakeup probe is answered.
func onWakeupProbe(act string) {
	if act == "" {
		return
	}
	if prev, _ := lastProbeActivation.Load().(string); prev != act {
		lastProbeActivation.Store(act)
		gateLog(gateEvent{Kind: "probe", ID: act})
	}
	from, _ := relistenFrom.Load().(string)
	if act == from || !relistenArmed.CompareAndSwap(true, false) {
		return
	}
	start := time.Now()
	closed, err := relisten()
	msg := fmt.Sprintf("closed listener and %d connections, listening afresh in %v", closed, time.Since(start).Round(time.Microsecond))
	if err != nil {
		msg += "; error: " + err.Error()
	}
	gateLog(gateEvent{Kind: "relisten", ID: act, Err: msg})
}

// relisten closes the listener and every open connection, listens afresh
// on the same port and opens the gate.
func relisten() (int, error) {
	gateMu.Lock()
	old := gateLn
	conns := gateConns
	gateConns = map[net.Conn]struct{}{}
	gateLn = nil
	gateMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	for c := range conns {
		_ = c.Close()
	}
	var ln *net.TCPListener
	var err error
	for range 100 {
		if ln, err = net.ListenTCP("tcp", &net.TCPAddr{Port: gatedPort}); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		return len(conns), err
	}
	gateMu.Lock()
	gateLn = ln
	gateMu.Unlock()
	go acceptGated(ln)
	openGate()
	return len(conns), nil
}

func serveGated(c net.Conn) {
	defer func() {
		gateMu.Lock()
		delete(gateConns, c)
		gateMu.Unlock()
		c.Close()
	}()
	for !gateRead.Load() {
		time.Sleep(20 * time.Millisecond)
	}
	br := bufio.NewReader(c)
	for {
		req, err := http.ReadRequest(br)
		if err != nil {
			if err != io.EOF {
				gateLog(gateEvent{Kind: "readerr", Remote: c.RemoteAddr().String(), Err: err.Error()})
			}
			return
		}
		body, err := io.ReadAll(req.Body)
		q := req.URL.Query()
		ev := gateEvent{Kind: "run", ID: q.Get("id"), Nonce: q.Get("nonce"), Remote: c.RemoteAddr().String()}
		if err != nil {
			ev.Err = err.Error()
		} else {
			ev.Err = fmt.Sprintf("body %d bytes", len(body))
		}
		gateLog(ev)
		fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: %d\r\n\r\n", len("ran "+ev.ID+" "+ev.Nonce))
		fmt.Fprintf(c, "ran %s %s", ev.ID, ev.Nonce)
		return
	}
}

// gate sets accept=0|1 and read=0|1, relisten=1 (arm relisten at the next
// new activation's wakeup probe) and autoreopen=1. accept=0 also kicks a pending accept()
// with a past deadline, so none is in flight.
func gate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if v := q.Get("read"); v != "" {
		gateRead.Store(v == "1")
	}
	if v := q.Get("accept"); v != "" {
		on := v == "1"
		gateAccept.Store(on)
		if ln := currentGateLn(); ln != nil {
			if on {
				_ = ln.SetDeadline(time.Time{})
			} else {
				_ = ln.SetDeadline(time.Now())
			}
		}
	}
	if v := q.Get("relisten"); v != "" {
		relistenFrom.Store(currentActivation())
		relistenArmed.Store(v == "1")
	}
	if v := q.Get("autoreopen"); v != "" {
		autoReopen.Store(v == "1")
	}
	if q.Get("reset") == "1" {
		gateMu.Lock()
		gateEvents = nil
		gateMu.Unlock()
	}
	gateMu.Lock()
	evs := append([]gateEvent{}, gateEvents...)
	gateMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"accept": gateAccept.Load(), "read": gateRead.Load(), "events": evs})
}
