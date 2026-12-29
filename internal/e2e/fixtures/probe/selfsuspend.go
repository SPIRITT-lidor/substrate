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
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// activation is the Activation-Id the last wakeup probe request carried.
var activation atomic.Value

// recordActivation keeps the activation each wakeup probe request names.
func recordActivation(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get("Activation-Id"); v != "" {
			activation.Store(v)
			onWakeupProbe(v)
		}
		next(w, r)
	}
}

func currentActivation() string {
	s, _ := activation.Load().(string)
	return s
}

// activationInfo reports the activation and ATE_ENDPOINT this process sees.
func activationInfo(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"activation":  currentActivation(),
		"ateEndpoint": os.Getenv("ATE_ENDPOINT"),
	})
}

// selfSuspend asks the worker to suspend this actor, as an actor library would:
// PUT $ATE_ENDPOINT/v1/suspend. Query: mode=sync|async, activation=<id>|current|none
// (default current), method (default PUT), host (Host header override), then
// exit=<code> to exit right after the answer, count=<n> to send n requests.
func selfSuspend(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	endpoint := cmp.Or(os.Getenv("ATE_ENDPOINT"), "http://169.254.17.1:8")
	var body string
	switch q.Get("mode") {
	case "sync":
		body = `{"mode":"DURABILITY_MODE_SYNCHRONOUS"}`
	case "async":
		body = `{"mode":"DURABILITY_MODE_ASYNCHRONOUS"}`
	}
	act := cmp.Or(q.Get("activation"), "current")
	if act == "current" {
		act = currentActivation()
	}
	count := 1
	if n := q.Get("count"); n != "" {
		if _, err := fmt.Sscan(n, &count); err != nil || count < 1 {
			http.Error(w, "bad count", http.StatusBadRequest)
			return
		}
	}
	client := &http.Client{Timeout: 5 * time.Second}
	var codes []int
	var lastErr string
	for range count {
		req, err := http.NewRequest(cmp.Or(q.Get("method"), http.MethodPut), endpoint+"/v1/suspend", strings.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if h := q.Get("host"); h != "" {
			req.Host = h
		}
		if d := q.Get("delay"); d != "" {
			req.Header.Set("X-Sandbox-Delay-Seconds", d)
		}
		if act != "none" && act != "" {
			req.Header.Set("Activation-Id", act)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err.Error()
			codes = append(codes, 0)
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		codes = append(codes, resp.StatusCode)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Connection", "close")
	_ = json.NewEncoder(w).Encode(map[string]any{"codes": codes, "activation": act, "error": lastErr})
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	if code := q.Get("exit"); code != "" {
		var c int
		if _, err := fmt.Sscan(code, &c); err == nil {
			os.Exit(c)
		}
	}
}

// onSIGTERM is what the probe does on SIGTERM: "" dies as before, "sync"
// self-suspends synchronously and waits, "ignore" keeps running.
var onSIGTERM atomic.Value

// armSIGTERM sets onSIGTERM from ?mode=.
func armSIGTERM(w http.ResponseWriter, r *http.Request) {
	onSIGTERM.Store(r.URL.Query().Get("mode"))
	w.WriteHeader(http.StatusOK)
}

func watchSIGTERM() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGTERM)
	go func() {
		for range ch {
			mode, _ := onSIGTERM.Load().(string)
			log.Printf("probe: SIGTERM, mode %q", mode)
			switch mode {
			case "ignore":
				continue
			case "sync":
				endpoint := cmp.Or(os.Getenv("ATE_ENDPOINT"), "http://169.254.17.1:8")
				req, _ := http.NewRequest(http.MethodPut, endpoint+"/v1/suspend", strings.NewReader(`{"mode":"DURABILITY_MODE_SYNCHRONOUS"}`))
				req.Header.Set("Activation-Id", currentActivation())
				resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
				if err != nil {
					log.Printf("probe: self-suspend at SIGTERM: %v", err)
				} else {
					log.Printf("probe: self-suspend at SIGTERM: %d", resp.StatusCode)
					resp.Body.Close()
				}
				continue
			}
			signal.Reset(syscall.SIGTERM)
			_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
		}
	}()
}
