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
	"fmt"
	"net/url"
	"slices"
	"strings"

	"go.ate.dev/substrate/internal/egresspolicy"
)

// CredentialPathPolicy narrows all credential injections for an exact host.
// Operator configuration, never a grant: the actor still needs an HTTPS rule.
// Only port 443 is permitted. A path prefix matches a complete path segment.
type CredentialPathPolicy struct {
	Host         string   `json:"host"`
	Methods      []string `json:"methods"`
	PathPrefixes []string `json:"path_prefixes"`
}

func canonicalCredentialPath(target string) (string, bool) {
	u, err := url.ParseRequestURI(target)
	if err != nil || u.IsAbs() || u.Host != "" || u.Fragment != "" || u.Path == "" ||
		u.EscapedPath() != u.Path || !strings.HasPrefix(u.Path, "/") || strings.Contains(u.Path, "//") {
		return "", false
	}
	for _, part := range strings.Split(u.Path, "/") {
		if part == "." || part == ".." {
			return "", false
		}
	}
	// Disallow ambiguous separators/parameters, encoding and non-ASCII paths.
	for _, c := range u.Path {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("/-._~", c)) {
			return "", false
		}
	}
	return u.Path, true
}

func validateCredentialPaths(policies []CredentialPathPolicy) error {
	seen := map[string]bool{}
	for _, p := range policies {
		host, err := egresspolicy.NormalizeAuthority(p.Host)
		if err != nil || host.Hostname != p.Host || host.Hostname == "" || host.Port != 0 || strings.Contains(p.Host, "*") || seen[p.Host] ||
			len(p.Methods) == 0 || len(p.PathPrefixes) == 0 {
			return fmt.Errorf("invalid credential path policy for %q", p.Host)
		}
		seen[p.Host] = true
		for _, method := range p.Methods {
			if !slices.Contains([]string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}, method) {
				return fmt.Errorf("invalid credential method for %q", p.Host)
			}
		}
		for _, prefix := range p.PathPrefixes {
			path, ok := canonicalCredentialPath(prefix)
			if !ok || path != prefix || strings.HasSuffix(prefix, "/") {
				return fmt.Errorf("invalid credential path prefix for %q", p.Host)
			}
		}
	}
	return nil
}

func (p *DestinationPolicy) allowsCredentialPath(dest egresspolicy.Destination, method, target string) bool {
	if p == nil {
		return true
	}
	for _, rule := range p.CredentialPaths {
		if rule.Host != dest.Hostname {
			continue
		}
		path, ok := canonicalCredentialPath(target)
		if !ok || dest.Port != 443 || !slices.Contains(rule.Methods, method) {
			return false
		}
		for _, prefix := range rule.PathPrefixes {
			if path == prefix || strings.HasPrefix(path, prefix+"/") {
				return true
			}
		}
		return false
	}
	return true
}
