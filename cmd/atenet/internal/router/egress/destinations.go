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
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"

	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"go.ate.dev/substrate/internal/egresspolicy"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"
)

// DestinationPolicy is platform configuration, never part of an actor's policy.
// An internal exception needs both an exact actor rule and this exact host/port.
// TLS passthrough has no internal exceptions.
type DestinationPolicy struct {
	TWSGatewayIP    netip.Addr             `json:"tws_gateway_ip"`
	Internal        []InternalDestination  `json:"internal"`
	DeniedCIDRs     []string               `json:"denied_cidrs"`
	CredentialPaths []CredentialPathPolicy `json:"credential_paths"`
	// Injection into a listed host's header only replaces a listed placeholder.
	CredentialPlaceholders []CredentialPlaceholderPolicy `json:"credential_placeholders"`
	denied                 []netip.Prefix
}
type InternalDestination struct {
	Host string `json:"host"`
	Port uint16 `json:"port"`
}

func (h *Handler) ConfigureDestinations(path string) error {
	p := &DestinationPolicy{}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, p); err != nil {
			return err
		}
	}
	if p.TWSGatewayIP.IsValid() && (permanentlyDenied(p.TWSGatewayIP) || !p.TWSGatewayIP.IsPrivate()) {
		return fmt.Errorf("tws_gateway_ip must name a private gateway")
	}
	for _, raw := range p.DeniedCIDRs {
		cidr, err := netip.ParsePrefix(raw)
		if err != nil {
			return err
		}
		p.denied = append(p.denied, cidr)
	}
	for _, d := range p.Internal {
		host, err := egresspolicy.NormalizeAuthority(d.Host)
		if err != nil || host.Hostname != d.Host || host.Port != 0 || d.Port == 0 || strings.Contains(d.Host, "*") || metadataHost(d.Host) {
			return fmt.Errorf("invalid internal destination %q:%d", d.Host, d.Port)
		}
	}
	if err := validateCredentialPaths(p.CredentialPaths); err != nil {
		return err
	}
	if err := validateCredentialPlaceholders(p.CredentialPlaceholders); err != nil {
		return err
	}
	h.destinations = p
	return nil
}

var nonPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/3"), netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"), netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"), netip.MustParsePrefix("ff00::/8"),
}

func metadataHost(host string) bool {
	return host == "metadata" || host == "metadata.google.internal" || strings.HasSuffix(host, ".metadata.google.internal")
}
func internalHost(host string) bool {
	return metadataHost(host) || host == "localhost" || !strings.Contains(host, ".") ||
		strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".internal") ||
		strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".svc") ||
		host == "int.spiritt.io" || strings.HasSuffix(host, ".int.spiritt.io")
}
func permanentlyDenied(ip netip.Addr) bool {
	ip = ip.Unmap()
	return !ip.IsValid() || ip.Zone() != "" || !ip.IsGlobalUnicast() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || (ip == netip.MustParseAddr("fd00:ec2::254") || ip == netip.MustParseAddr("fd20:ce::254"))
}
func (p *DestinationPolicy) public(ip netip.Addr) bool {
	ip = ip.Unmap()
	if permanentlyDenied(ip) || (ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip)) {
		return false
	}
	for _, block := range nonPublic {
		if block.Contains(ip) {
			return false
		}
	}
	for _, block := range p.denied {
		if block.Contains(ip) {
			return false
		}
	}
	return true
}

const twsDomain = "tws.preview-test.spiritt.io"

func (p *DestinationPolicy) twsAddress(host string, port uint16, exact bool, twsWildcard ...bool) netip.Addr {
	if port != 443 || !p.TWSGatewayIP.IsValid() {
		return netip.Addr{}
	}
	if host == twsDomain || host == "kc-"+twsDomain {
		if exact {
			return p.TWSGatewayIP.Unmap()
		}
		return netip.Addr{}
	}
	if !exact && (len(twsWildcard) == 0 || !twsWildcard[0]) {
		return netip.Addr{}
	}
	label, found := strings.CutSuffix(host, "."+twsDomain)
	if !found || len(label) != 10 {
		return netip.Addr{}
	}
	for _, c := range label {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return netip.Addr{}
		}
	}
	return p.TWSGatewayIP.Unmap()
}

func (p *DestinationPolicy) internalAllowed(host string, port uint16, exact bool, twsWildcard ...bool) bool {
	if metadataHost(host) {
		return false
	}
	if p.twsAddress(host, port, exact, twsWildcard...).IsValid() {
		return true
	}
	if !exact {
		return false
	}
	for _, d := range p.Internal {
		if d.Host == host && d.Port == port {
			return true
		}
	}
	return false
}

// selectAddress checks every answer, then returns a literal that Envoy dials
// without another lookup. Rebinding and mixed public/private answers fail closed.
func (p *DestinationPolicy) selectAddress(host string, port uint16, exact bool, ips []netip.Addr, twsWildcard ...bool) (string, error) {
	internal := p.internalAllowed(host, port, exact, twsWildcard...)
	pinned := p.twsAddress(host, port, exact, twsWildcard...)
	if port == 0 || len(ips) == 0 || metadataHost(host) || (host != "" && internalHost(host) && !internal) {
		return "", fmt.Errorf("destination denied")
	}
	for _, ip := range ips {
		if permanentlyDenied(ip) || (pinned.IsValid() && ip.Unmap() != pinned) || (!internal && !p.public(ip)) {
			return "", fmt.Errorf("destination address denied")
		}
	}
	return net.JoinHostPort(ips[0].Unmap().String(), strconv.Itoa(int(port))), nil
}
func (p *DestinationPolicy) resolve(ctx context.Context, dest egresspolicy.Destination, exact bool, twsWildcard ...bool) (string, error) {
	internal := p.internalAllowed(dest.Hostname, dest.Port, exact, twsWildcard...)
	if dest.Hostname != "" && internalHost(dest.Hostname) && !internal {
		return "", fmt.Errorf("internal host denied")
	}
	ips := []netip.Addr{dest.IP}
	if dest.Hostname != "" {
		var err error
		ips, err = net.DefaultResolver.LookupNetIP(ctx, "ip", dest.Hostname)
		if err != nil {
			return "", err
		}
	}
	return p.selectAddress(dest.Hostname, dest.Port, exact, ips, twsWildcard...)
}

// Check is Envoy's network ext_authz call on the already policy-authorized
// TLS passthrough chain. It sees only the ClientHello SNI, never decrypted TLS.
// The CONNECT-authorized port is carried separately as immutable filter state.
func (h *Handler) Check(ctx context.Context, req *authv3.CheckRequest) (*authv3.CheckResponse, error) {
	deny := &authv3.CheckResponse{Status: &status.Status{Code: int32(codes.PermissionDenied)}}
	if h.destinations == nil {
		return deny, nil
	}
	attrs := req.GetAttributes()
	dest, err := egresspolicy.NormalizeAuthority(attrs.GetTlsSession().GetSni())
	if err != nil || dest.Hostname == "" || dest.Port != 0 {
		return deny, nil
	}
	// The CONNECT-authorized port stays in Envoy filter state. Only the host
	// is resolved here; passthrough permits no internal destination at any port.
	dest.Port = 443
	address, err := h.destinations.resolve(ctx, dest, false)
	if err != nil {
		return deny, nil
	}
	return &authv3.CheckResponse{Status: &status.Status{Code: int32(codes.OK)}, DynamicMetadata: &structpb.Struct{Fields: map[string]*structpb.Value{"host": structpb.NewStringValue(strings.TrimSuffix(address, ":443"))}}}, nil
}
