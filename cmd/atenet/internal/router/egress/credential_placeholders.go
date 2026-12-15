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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

// SpirittRegistryConnection is the only Connection a placeholder policy
// applies to: the scope's SPIRITT registry Connection for the host.
const SpirittRegistryConnection = "spiritt-registry"

// CredentialPlaceholderPolicy narrows the injection of the scope's SPIRITT
// registry Connection into one header at an exact host to requests that carry
// one of Values, compared exactly. Any other value is the actor's own
// credential: the request keeps it and nothing is fetched. A request without
// the header is unchanged, as upstream. Every other injection at the host (a
// person's own Connection, an explicit credential) keeps upstream's rule.
// Operator configuration, never a grant: it only ever removes injections.
type CredentialPlaceholderPolicy struct {
	Host       string   `json:"host"`
	Header     string   `json:"header"`     // lowercase
	Connection string   `json:"connection"` // SpirittRegistryConnection
	Values     []string `json:"values"`
}

func validateCredentialPlaceholders(policies []CredentialPlaceholderPolicy) error {
	seen := map[string]bool{}
	for _, p := range policies {
		host, err := egresspolicy.NormalizeAuthority(p.Host)
		key := p.Host + "\x00" + p.Header
		if err != nil || host.Hostname != p.Host || host.Hostname == "" || host.Port != 0 || strings.Contains(p.Host, "*") ||
			seen[key] || validateInjectHeader(p.Header) != nil || strings.ToLower(p.Header) != p.Header ||
			p.Connection != SpirittRegistryConnection || len(p.Values) == 0 {
			return fmt.Errorf("invalid credential placeholder policy for %q %q", p.Host, p.Header)
		}
		seen[key] = true
		for _, v := range p.Values {
			if v == "" || strings.ContainsAny(v, "\r\n\x00") {
				return fmt.Errorf("invalid credential placeholder for %q %q", p.Host, p.Header)
			}
		}
	}
	return nil
}

// injectsInto reports whether inj may replace the header the request carries
// with value.
func (p *DestinationPolicy) injectsInto(ref resources.ActorRef, dest egresspolicy.Destination, inj *ateapi.CredentialHeader, value string) bool {
	if p == nil {
		return true
	}
	header := strings.ToLower(inj.GetHeader())
	for _, rule := range p.CredentialPlaceholders {
		if rule.Host == dest.Hostname && rule.Header == header &&
			connectionOf(inj.GetCredentialUri()) == spirittRegistryConnectionID(ref.Atespace, rule.Host) {
			return slices.Contains(rule.Values, value)
		}
	}
	return true
}

// spirittRegistryConnectionID is the platform's id of a scope's registry
// Connection for host (spiritt_platform/integrations/registry.py
// connection_id). The provider serves a Connection only to actors of the
// atespace that owns it, so the actor's atespace names it.
func spirittRegistryConnectionID(atespace, host string) string {
	sum := sha256.Sum256([]byte("registry\x00" + atespace + "\x00" + host))
	return hex.EncodeToString(sum[:])[:32]
}

// connectionOf returns the Connection id of an
// ate-secret://openbao/<org>/connections/<id>/<binding>/value URI, or "".
func connectionOf(uri string) string {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "ate-secret" || u.Host != "openbao" {
		return ""
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) != 5 || parts[1] != "connections" || parts[4] != "value" {
		return ""
	}
	return parts[2]
}
