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
	"encoding/base64"
	"errors"
	"os"
	"strings"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/credprovider/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

func basic(user, password string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
}

const garHost = "us-central1-docker.pkg.dev"

// The workspace's registry Connection id for garHost: the vector
// tests/unit/test_registry_integration.py pins for connection_id.
const registryURI = "ate-secret://openbao/org/connections/9cc2ec8f78b8e8c015b623fc55c1fad4/0123456789abcdef0123456789abcdef/value"

var workspace = resources.ActorRef{Atespace: "ws-abc123", Name: "pi--production"}

func garPlaceholderHandler() *Handler {
	return &Handler{destinations: &DestinationPolicy{CredentialPlaceholders: []CredentialPlaceholderPolicy{{
		Host: garHost, Header: "authorization", Connection: SpirittRegistryConnection,
		Values: []string{basic("oauth2accesstoken", "injected-by-egress"), basic("oauth2accesstoken", "egress-injects")},
	}}}}
}

func effectsFor(uri string) *ateapi.HttpRuleEffects {
	return &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{Header: "Authorization", CredentialUri: uri}}}
}

func garEffects() *ateapi.HttpRuleEffects { return effectsFor(registryURI) }

func TestSpirittRegistryConnectionID(t *testing.T) {
	if got := spirittRegistryConnectionID("ws-abc123", garHost); got != "9cc2ec8f78b8e8c015b623fc55c1fad4" {
		t.Fatalf("connection id %s differs from the platform's connection_id", got)
	}
	for _, uri := range []string{"ate-secret://openbao/org/connections/x/b/value", "ate-secret://openbao/org/path/x/b/value",
		"ate-secret://k8s.io/org/connections/x/b/value", "ate-secret://openbao/org/connections/x/b/other", ""} {
		if want := map[bool]string{true: "x"}[uri == "ate-secret://openbao/org/connections/x/b/value"]; connectionOf(uri) != want {
			t.Fatalf("connectionOf(%q) = %q", uri, connectionOf(uri))
		}
	}
}

// A person's own Connection or an explicit credential at the same host keeps
// upstream's rule: any placeholder is replaced (the provider boundary is
// reached), so existing user-managed injection keeps working.
func TestCredentialPlaceholderOtherCredentialsKeepUpstreamRule(t *testing.T) {
	h := garPlaceholderHandler()
	dest := egresspolicy.Destination{Hostname: garHost, Port: 443}
	for name, ref := range map[string]struct {
		actor resources.ActorRef
		uri   string
	}{
		"own static connection": {workspace, "ate-secret://openbao/org/connections/0123456789abcdef0123456789abcdef/fedcba9876543210fedcba9876543210/value"},
		"explicit credential":   {workspace, "ate-secret://openbao/org/egress/gar/value"},
		"another scope's id":    {resources.ActorRef{Atespace: "ws-other"}, registryURI},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := h.applyEffects(context.Background(), ref.actor, dest,
				map[string]string{":method": "GET", ":path": "/v2/token", "authorization": basic("_json_key", "my-own-placeholder")}, effectsFor(ref.uri), nil)
			var denied *extproc.ReqError
			if !errors.As(err, &denied) || denied.StatusCode != 500 {
				t.Fatalf("user-managed injection changed: %v", err)
			}
		})
	}
}

// The handler has no provider: a request the policy injects into reaches the
// provider boundary and fails there with 500, while a request it leaves alone
// returns no mutation and no error, so no credential was fetched.
func TestCredentialPlaceholderForeignCredentialPassesThrough(t *testing.T) {
	h := garPlaceholderHandler()
	dest := egresspolicy.Destination{Hostname: garHost, Port: 443}
	for name, value := range map[string]string{
		// gcloud / docker-credential-gcr access token, a service account key,
		// and a registry token the actor got from GAR with its own credential.
		"own access token": basic("oauth2accesstoken", "users-own-access-token"),
		"own json key":     basic("_json_key", `{"type":"service_account"}`),
		"own bearer":       "Bearer users-own-registry-token",
		// The SPIRITT flow's own Bearer: GAR issued it for the injected Basic,
		// so it already authenticates as the workspace and must pass unchanged.
		"spiritt bearer": "Bearer gar-issued-for-spiritt",
		// Not exact: scheme case and padding are the actor's own value.
		"placeholder in other case": "basic " + basic("oauth2accesstoken", "egress-injects")[len("Basic "):],
		"placeholder with suffix":   basic("oauth2accesstoken", "egress-injects-x"),
	} {
		t.Run(name, func(t *testing.T) {
			set, err := h.applyEffects(context.Background(), workspace, dest,
				map[string]string{":method": "GET", ":path": "/v2/p/r/manifests/t", "authorization": value}, garEffects(), nil)
			if err != nil || set != nil {
				t.Fatalf("foreign credential was touched: %v %v", set, err)
			}
		})
	}
}

func TestCredentialPlaceholderIsReplaced(t *testing.T) {
	h := garPlaceholderHandler()
	dest := egresspolicy.Destination{Hostname: garHost, Port: 443}
	for _, password := range []string{"injected-by-egress", "egress-injects"} {
		t.Run(password, func(t *testing.T) {
			// The Docker token flow's Basic leg: GET <realm>?scope=...
			_, err := h.applyEffects(context.Background(), workspace, dest,
				map[string]string{":method": "GET", ":path": "/v2/token?scope=repository:p/r:pull",
					"authorization": basic("oauth2accesstoken", password)}, garEffects(), nil)
			var denied *extproc.ReqError
			if !errors.As(err, &denied) || denied.StatusCode != 500 {
				t.Fatalf("placeholder did not reach the provider boundary: %v", err)
			}
		})
	}
}

func TestCredentialPlaceholderAnonymousRequestUnchanged(t *testing.T) {
	// Docker's ping (GET /v2/ without Authorization) must still get GAR's
	// Bearer challenge: injecting here would answer 200 and stop a client
	// with its own credential from ever sending it.
	h := garPlaceholderHandler()
	set, err := h.applyEffects(context.Background(), workspace,
		egresspolicy.Destination{Hostname: garHost, Port: 443},
		map[string]string{":method": "GET", ":path": "/v2/"}, garEffects(), nil)
	if err != nil || set != nil {
		t.Fatalf("anonymous request changed: %v %v", set, err)
	}
}

func TestCredentialPlaceholderOtherHostsUnchanged(t *testing.T) {
	// Hosts without a placeholder policy keep upstream's replace-any-value rule.
	h := garPlaceholderHandler()
	_, err := h.applyEffects(context.Background(), workspace,
		egresspolicy.Destination{Hostname: "europe-west1-docker.pkg.dev", Port: 443},
		map[string]string{":method": "GET", ":path": "/v2/token", "authorization": "Bearer anything"}, garEffects(), nil)
	var denied *extproc.ReqError
	if !errors.As(err, &denied) || denied.StatusCode != 500 {
		t.Fatalf("host without a placeholder policy changed: %v", err)
	}
	// Another header at the same host keeps it too.
	effects := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{
		{Header: "x-api-key", CredentialUri: registryURI},
	}}
	_, err = h.applyEffects(context.Background(), workspace,
		egresspolicy.Destination{Hostname: garHost, Port: 443},
		map[string]string{":method": "GET", ":path": "/", "x-api-key": "anything"}, effects, nil)
	if !errors.As(err, &denied) || denied.StatusCode != 500 {
		t.Fatalf("other header changed: %v", err)
	}
}

func TestCredentialPlaceholderConfigFailsClosed(t *testing.T) {
	ok := CredentialPlaceholderPolicy{Host: garHost, Header: "authorization", Connection: SpirittRegistryConnection, Values: []string{"Basic x"}}
	if err := validateCredentialPlaceholders([]CredentialPlaceholderPolicy{ok}); err != nil {
		t.Fatal(err)
	}
	for _, rule := range []CredentialPlaceholderPolicy{
		{Host: garHost, Header: "authorization", Values: []string{"Basic x"}},
		{Host: garHost, Header: "authorization", Connection: "any", Values: []string{"Basic x"}},
		{Host: "*.pkg.dev", Header: "authorization", Values: []string{"Basic x"}},
		{Host: garHost + ":443", Header: "authorization", Values: []string{"Basic x"}},
		{Host: garHost, Header: "Authorization", Values: []string{"Basic x"}},
		{Host: garHost, Header: ":path", Values: []string{"Basic x"}},
		{Host: garHost, Header: "authorization"},
		{Host: garHost, Header: "authorization", Values: []string{""}},
		{Host: garHost, Header: "authorization", Values: []string{"Basic x\r\nx-evil: 1"}},
	} {
		if validateCredentialPlaceholders([]CredentialPlaceholderPolicy{rule}) == nil {
			t.Fatalf("accepted %#v", rule)
		}
	}
	if validateCredentialPlaceholders([]CredentialPlaceholderPolicy{ok, ok}) == nil {
		t.Fatal("accepted a duplicate host and header")
	}
}

func TestCredentialPlaceholderConfigured(t *testing.T) {
	path := t.TempDir() + "/destinations.json"
	if err := os.WriteFile(path, []byte(`{"credential_placeholders": [
		{"host": "us-central1-docker.pkg.dev", "header": "authorization", "connection": "spiritt-registry", "values": ["Basic x"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &Handler{}
	if err := h.ConfigureDestinations(path); err != nil {
		t.Fatal(err)
	}
	dest := egresspolicy.Destination{Hostname: garHost, Port: 443}
	inj := garEffects().GetReplaceHeaders()[0]
	if h.destinations.injectsInto(workspace, dest, inj, "Bearer own") || !h.destinations.injectsInto(workspace, dest, inj, "Basic x") {
		t.Fatal("configured placeholder policy not applied")
	}
	if err := os.WriteFile(path, []byte(`{"credential_placeholders": [{"host": "*", "header": "authorization", "connection": "spiritt-registry", "values": ["x"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if (&Handler{}).ConfigureDestinations(path) == nil {
		t.Fatal("invalid placeholder policy accepted")
	}
}

// The SPIRITT registry flow end to end at the gateway: the ping is not
// touched, the token request's placeholder Basic becomes the workspace's
// credential, and the Bearer token GAR answered for it then passes unchanged.
func TestCredentialPlaceholderSpirittTokenFlow(t *testing.T) {
	spiritt := basic("oauth2accesstoken", "federated-token")
	provider := &fakeProvider{resp: &credprovider.FetchSecretResponse{OpaqueBytes: []byte(spiritt)}}
	h := garPlaceholderHandler()
	h.providers = map[string]credprovider.CredentialProviderClient{"": provider}
	dest := egresspolicy.Destination{Hostname: garHost, Port: 443}
	apply := func(headers map[string]string) []*corev3.HeaderValueOption {
		t.Helper()
		set, err := h.applyEffects(context.Background(), workspace, dest, headers, garEffects(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return set
	}
	if apply(map[string]string{":method": "GET", ":path": "/v2/"}) != nil || provider.got != nil {
		t.Fatal("ping changed")
	}
	set := apply(map[string]string{":method": "GET", ":path": "/v2/token?scope=repository:p/r:push,pull&service=" + garHost,
		"authorization": basic("oauth2accesstoken", "egress-injects")})
	if len(set) != 1 || !strings.EqualFold(set[0].GetHeader().GetKey(), "authorization") ||
		string(set[0].GetHeader().GetRawValue()) != spiritt ||
		set[0].GetAppendAction() != corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD {
		t.Fatalf("placeholder not replaced with the workspace credential: %v", set)
	}
	if provider.got.GetUri() != registryURI {
		t.Fatalf("wrong credential fetched: %v", provider.got)
	}
	provider.got = nil
	if apply(map[string]string{":method": "PUT", ":path": "/v2/p/r/manifests/t", "authorization": "Bearer gar-issued"}) != nil ||
		provider.got != nil {
		t.Fatal("bearer token changed")
	}
}
