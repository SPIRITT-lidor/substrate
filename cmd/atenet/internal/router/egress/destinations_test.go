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

func TestTWSGatewayPinsOnlyItsAPIKeycloakAndWorkspaceHosts(t *testing.T) {
	vip := netip.MustParseAddr("10.12.223.12")
	prod := netip.MustParseAddr("10.2.223.151")
	p := DestinationPolicy{TWSGatewayIP: vip}
	for _, tc := range []struct {
		host  string
		port  uint16
		exact bool
		ips   []netip.Addr
		allow bool
	}{
		{"tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, true},
		{"kc-tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, true},
		{"012345abcf.tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, true},
		{"012345abcf.tws.preview-test.spiritt.io", 443, false, []netip.Addr{vip}, false},
		{"twss.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, false},
		{"gate.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, false},
		{"foo.012345abcf.tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, false},
		{"g12345abcf.tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip}, false},
		{"tws.preview-test.spiritt.io", 80, true, []netip.Addr{vip}, false},
		{"tws.preview-test.spiritt.io", 443, true, []netip.Addr{vip, prod}, false},
		{"tws.preview-test.spiritt.io", 443, true, []netip.Addr{prod}, false},
	} {
		_, err := p.selectAddress(tc.host, tc.port, tc.exact, tc.ips)
		if (err == nil) != tc.allow {
			t.Errorf("selectAddress(%q, %d, %t, %v) err=%v, allow=%t", tc.host, tc.port, tc.exact, tc.ips, err, tc.allow)
		}
	}
}

func TestTWSWildcardRequiresItsOwnHTTPSRuleAndPinsEveryAnswer(t *testing.T) {
	p := DestinationPolicy{TWSGatewayIP: netip.MustParseAddr("10.12.223.12")}
	vip := p.TWSGatewayIP
	public := netip.MustParseAddr("8.8.8.8")
	prod := netip.MustParseAddr("10.2.223.151")
	workspace := "012345abcf.tws.preview-test.spiritt.io"
	for _, tc := range []struct {
		name, pattern, host string
		port                uint16
		rulePorts           []int32
		ips                 []netip.Addr
		allow               bool
	}{
		{"one label", "*.tws.preview-test.spiritt.io", workspace, 443, nil, []netip.Addr{vip, vip}, true},
		{"public answer", "*.tws.preview-test.spiritt.io", workspace, 443, nil, []netip.Addr{public, vip}, false},
		{"mixed private answers", "*.tws.preview-test.spiritt.io", workspace, 443, nil, []netip.Addr{vip, prod}, false},
		{"sibling host", "*.tws.preview-test.spiritt.io", "gate.preview-test.spiritt.io", 443, nil, []netip.Addr{vip}, false},
		{"apex", "*.tws.preview-test.spiritt.io", "tws.preview-test.spiritt.io", 443, nil, []netip.Addr{vip}, false},
		{"nested label", "*.tws.preview-test.spiritt.io", "x." + workspace, 443, nil, []netip.Addr{vip}, false},
		{"not a workspace", "*.tws.preview-test.spiritt.io", "not-a-workspace.tws.preview-test.spiritt.io", 443, nil, []netip.Addr{vip}, false},
		{"suffix confusion", "*.tws.preview-test.spiritt.io", workspace + ".example.com", 443, nil, []netip.Addr{public}, false},
		{"global wildcard", "*", workspace, 443, nil, []netip.Addr{vip}, false},
		{"other preview wildcard", "*.preview-test.spiritt.io", "tws.preview-test.spiritt.io", 443, nil, []netip.Addr{vip}, false},
		{"other port", "*.tws.preview-test.spiritt.io", workspace, 8443, []int32{8443}, []netip.Addr{vip}, false},
		{"mixed ports", "*.tws.preview-test.spiritt.io", workspace, 443, []int32{443, 8443}, []netip.Addr{vip}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			https := &ateapi.HttpsRule{Hostnames: []string{tc.pattern}}
			if tc.rulePorts != nil {
				https.Ports = &ateapi.Ports{Numbers: tc.rulePorts}
			}
			policy, errs := egresspolicy.Compile(&ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{Https: https}}})
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			dest := egresspolicy.Destination{Hostname: tc.host, Port: tc.port}
			decision := policy.EvaluateRequest(dest, true)
			if !decision.Allowed {
				if tc.allow {
					t.Fatal("caller rule refused the workspace")
				}
				return
			}
			address, err := p.selectAddress(tc.host, tc.port, policy.ExactRequestRule(decision.RuleIndex, dest.Hostname), tc.ips,
				policy.HTTPSWildcardRequestRule(decision.RuleIndex, "*."+twsDomain, dest))
			if tc.allow && (err != nil || address != "10.12.223.12:443") || !tc.allow && err == nil {
				t.Fatalf("address=%q, err=%v, want allowed=%t", address, err, tc.allow)
			}
		})
	}
}
