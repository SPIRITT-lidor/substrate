// Copyright 2026 Google LLC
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

package egress

import (
	"context"
	"errors"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

func TestCredentialPathBoundary(t *testing.T) {
	rule := CredentialPathPolicy{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api/codex"}}
	policy := &DestinationPolicy{CredentialPaths: []CredentialPathPolicy{rule}}
	if err := validateCredentialPaths(policy.CredentialPaths); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"/backend-api/codex", true}, {"/backend-api/codex/responses", true},
		{"/backend-api/codex/responses?model=small", true},
		{"/api/auth/session", false}, {"/backend-api/codex-other", false},
		{"/backend-api/codex/../auth", false}, {"/backend-api/codex/./responses", false},
		{"/backend-api/codex/%2e%2e/auth", false}, {"/backend-api/codex/%252e%252e/auth", false},
		{"/backend-api/codex%2fresponses", false}, {"/backend-api/codex//responses", false},
		{"//backend-api/codex/responses", false}, {"https://chatgpt.com/backend-api/codex/responses", false},
		{"/backend-api/codex;other/responses", false}, {"/backend-api/codex\\responses", false},
		{"/backend-api/codex/responses#fragment", false}, {"*", false}, {"", false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			dest := egresspolicy.Destination{Hostname: "chatgpt.com", Port: 443}
			if got := policy.allowsCredentialPath(dest, "POST", tc.path); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
			if policy.allowsCredentialPath(dest, "GET", tc.path) {
				t.Fatal("wrong method allowed")
			}
			dest.Port = 8443
			if policy.allowsCredentialPath(dest, "POST", tc.path) {
				t.Fatal("wrong port allowed")
			}
		})
	}
	if !policy.allowsCredentialPath(egresspolicy.Destination{Hostname: "other.example", Port: 443}, "GET", "/") {
		t.Fatal("ordinary destination changed")
	}
}

func TestCredentialPathConfigFailsClosed(t *testing.T) {
	for _, rule := range []CredentialPathPolicy{
		{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api/"}},
		{Host: "*.chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api"}},
		{Host: "chatgpt.com", Methods: []string{"post"}, PathPrefixes: []string{"/backend-api"}},
		{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api?x=1"}},
		{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api/%2f"}},
		{Host: "chatgpt.com", Methods: []string{"POST"}},
		{Host: "chatgpt.com", PathPrefixes: []string{"/backend-api"}},
	} {
		if validateCredentialPaths([]CredentialPathPolicy{rule}) == nil {
			t.Fatalf("accepted %#v", rule)
		}
	}
}

func TestCredentialPathDeniedBeforeLookup(t *testing.T) {
	h := &Handler{destinations: &DestinationPolicy{CredentialPaths: []CredentialPathPolicy{
		{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api/codex"}},
	}}}
	effects := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{
		{Header: "authorization", CredentialUri: "ate-secret://openbao/org/path/access_token"},
	}}
	_, err := h.applyEffects(context.Background(), resources.ActorRef{},
		egresspolicy.Destination{Hostname: "chatgpt.com", Port: 443},
		map[string]string{":method": "POST", ":path": "/api/auth/session", "authorization": "placeholder"}, effects, nil)
	// A missing provider normally produces 500. The path guard must deny first.
	var denied *extproc.ReqError
	if !errors.As(err, &denied) || denied.StatusCode != 403 {
		t.Fatalf("path did not deny before provider lookup: %v", err)
	}
	_, err = h.applyEffects(context.Background(), resources.ActorRef{},
		egresspolicy.Destination{Hostname: "chatgpt.com", Port: 443},
		map[string]string{":method": "POST", ":path": "/backend-api/codex/responses", "authorization": "placeholder"}, effects, nil)
	if !errors.As(err, &denied) || denied.StatusCode != 500 {
		t.Fatalf("allowed path did not reach provider boundary: %v", err)
	}
	_, err = h.applyEffects(context.Background(), resources.ActorRef{},
		egresspolicy.Destination{Hostname: "chatgpt.com", Port: 443},
		map[string]string{":method": "GET", ":path": "/api/auth/session"}, effects, nil)
	if err != nil {
		t.Fatalf("credential-free request changed: %v", err)
	}
}

// The upstream HTTP leg can carry credential effects even on port 443.
// Operator path scopes must not turn that into cleartext credential injection.
func TestCredentialPathsRequireTLSBeforeLookup(t *testing.T) {
	policy := cleartextInjectionPolicy("chatgpt.com")
	policy.Rules[0].Http.Ports = ports(443)
	h := policyHandler(policy)
	h.destinations = &DestinationPolicy{CredentialPaths: []CredentialPathPolicy{{Host: "chatgpt.com", Methods: []string{"POST"}, PathPrefixes: []string{"/backend-api/codex"}}}}
	md := innerMetadata(extproc.EgressCleartextFilterChainName, "POST", "chatgpt.com:443", dialed("93.184.216.34:443"))
	md.Headers[":path"] = "/backend-api/codex/responses"
	md.Headers["authorization"] = "placeholder"
	_, err := h.HandleRequestHeaders(context.Background(), md)
	wantStatus(t, err, 403)
}
