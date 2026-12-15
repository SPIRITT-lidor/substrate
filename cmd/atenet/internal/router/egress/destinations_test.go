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
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/egresspolicy"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"
	"net/netip"
	"testing"
)

func TestDestinationAddresses(t *testing.T) {
	p := &DestinationPolicy{denied: []netip.Prefix{netip.MustParsePrefix("35.240.0.0/16")}}
	for _, raw := range []string{"0.0.0.0", "0.1.2.3", "10.0.0.1", "100.64.0.1", "127.1.2.3", "169.254.169.254", "172.16.2.3", "192.168.1.1", "192.0.0.1", "198.18.1.1", "224.0.0.1", "255.255.255.255", "::", "::1", "::ffff:169.254.169.254", "64:ff9b::a00:1", "fd00:ec2::254", "fc00::1", "fe80::1", "ff02::1", "2001:db8::1", "2002:a00:1::1", "35.240.3.4"} {
		t.Run(raw, func(t *testing.T) {
			if p.public(netip.MustParseAddr(raw)) {
				t.Fatal("non-public destination allowed")
			}
		})
	}
	for _, raw := range []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8"} {
		if !p.public(netip.MustParseAddr(raw)) {
			t.Fatalf("public address denied: %s", raw)
		}
	}
}
func TestResolvedDestinationPin(t *testing.T) {
	p := &DestinationPolicy{Internal: []InternalDestination{{Host: "gateway.int.spiritt.io", Port: 443}}}
	public := netip.MustParseAddr("8.8.8.8")
	private := netip.MustParseAddr("10.1.2.3")
	for _, tc := range []struct {
		name, host string
		port       uint16
		exact      bool
		ips        []netip.Addr
		allowed    bool
	}{
		{"public", "example.com", 443, false, []netip.Addr{public}, true},
		{"dns rebind", "example.com", 443, true, []netip.Addr{private}, false},
		{"mixed answers", "example.com", 443, true, []netip.Addr{public, private}, false},
		{"exact exception", "gateway.int.spiritt.io", 443, true, []netip.Addr{private}, true},
		{"wildcard exception", "gateway.int.spiritt.io", 443, false, []netip.Addr{private}, false},
		{"wrong port", "gateway.int.spiritt.io", 80, true, []netip.Addr{private}, false},
		{"metadata name", "metadata.google.internal", 80, true, []netip.Addr{public}, false},
		{"metadata IP exception", "gateway.int.spiritt.io", 443, true, []netip.Addr{netip.MustParseAddr("169.254.169.254")}, false},
		{"openbao public IP", "openbao.int.spiritt.io", 443, true, []netip.Addr{public}, false},
		{"service DNS", "kubernetes.default.svc.cluster.local", 443, true, []netip.Addr{public}, false},
		{"empty answer", "example.com", 443, true, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, err := p.selectAddress(tc.host, tc.port, tc.exact, tc.ips)
			if (err == nil) != tc.allowed {
				t.Fatalf("address=%q err=%v", address, err)
			}
			if err == nil {
				parsed, e := netip.ParseAddrPort(address)
				if e != nil || parsed.Addr() != tc.ips[0] {
					t.Fatalf("dial not pinned: %q", address)
				}
			}
		})
	}
}
func TestWildcardHTTPDeniesMetadataAndOpenBao(t *testing.T) {
	h := policyHandler(httpPolicy("*"))
	if err := h.ConfigureDestinations(""); err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"169.254.169.254", "metadata.google.internal", "openbao.int.spiritt.io", "10.1.2.3", "[fd00:ec2::254]", "127.0.0.1"} {
		if _, err := h.HandleRequestHeaders(context.Background(), requestMetadata(host)); err == nil {
			t.Fatalf("wildcard admitted %s", host)
		}
	}
}
func TestPassthroughRefusesInternalAndMissingMetadata(t *testing.T) {
	h := &Handler{destinations: &DestinationPolicy{}}
	for _, host := range []string{"metadata.google.internal", "openbao.int.spiritt.io", "127.0.0.1", ""} {
		req := &authv3.CheckRequest{Attributes: &authv3.AttributeContext{TlsSession: &authv3.AttributeContext_TLSSession{Sni: host}, MetadataContext: &corev3.Metadata{FilterMetadata: map[string]*structpb.Struct{"dev.ate.egress": {Fields: map[string]*structpb.Value{"dialed_port": structpb.NewStringValue("443")}}}}}}
		res, err := h.Check(context.Background(), req)
		if err != nil || res.GetStatus().GetCode() != int32(codes.PermissionDenied) {
			t.Fatalf("passthrough admitted %q: %v %v", host, res, err)
		}
	}
	res, _ := h.Check(context.Background(), &authv3.CheckRequest{})
	if res.GetStatus().GetCode() != int32(codes.PermissionDenied) {
		t.Fatal("missing port admitted")
	}
}
func TestInternalRuleRequiresExactHostname(t *testing.T) {
	for _, pattern := range []string{"*", "*.int.spiritt.io", "gateway.int.spiritt.io"} {
		p, errs := egresspolicy.Compile(&ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{Hostnames: []string{pattern}}}}})
		if len(errs) > 0 {
			t.Fatal(errs)
		}
		dest := egresspolicy.Destination{Hostname: "gateway.int.spiritt.io", Port: 443}
		d := p.EvaluateRequest(dest, true)
		if got := p.ExactRequestRule(d.RuleIndex, dest.Hostname); got != (pattern == dest.Hostname) {
			t.Fatalf("%s exact=%v", pattern, got)
		}
	}
}

func TestNewHandlerDefaultsToPublicOnly(t *testing.T) {
	h := New(nil, nil, 0, nil, nil, nil, nil)
	if h.destinations == nil || h.destinations.public(netip.MustParseAddr("169.254.169.254")) {
		t.Fatal("destination guard disabled by default")
	}
}
