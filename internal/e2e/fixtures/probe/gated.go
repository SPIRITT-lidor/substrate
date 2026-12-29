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
	gateLn     *net.TCPListener
	gateMu     sync.Mutex
	gateEvents []gateEvent
	gateSeq    atomic.Int64
)

type gateEvent struct {
	Seq    int64  `json:"seq"`
	Kind   string `json:"kind"` // accept, run, readerr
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
	gateLn = ln
	go func() {
		for {
			for !gateAccept.Load() {
				time.Sleep(20 * time.Millisecond)
			}
			c, err := ln.Accept()
			if err != nil {
				// The deadline that /gate sets to stop accept() lands here.
				time.Sleep(20 * time.Millisecond)
				continue
			}
			gateLog(gateEvent{Kind: "accept", Remote: c.RemoteAddr().String()})
			go serveGated(c)
		}
	}()
}

func serveGated(c net.Conn) {
	defer c.Close()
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

// gate sets accept=0|1 and read=0|1. accept=0 also kicks a pending accept()
// with a past deadline, so none is in flight.
func gate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if v := q.Get("read"); v != "" {
		gateRead.Store(v == "1")
	}
	if v := q.Get("accept"); v != "" {
		on := v == "1"
		gateAccept.Store(on)
		if gateLn != nil {
			if on {
				_ = gateLn.SetDeadline(time.Time{})
			} else {
				_ = gateLn.SetDeadline(time.Now())
			}
		}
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
