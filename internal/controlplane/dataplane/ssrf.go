package dataplane

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
)

var (
	ErrEndpointRejected = errors.New("dataplane: endpoint rejected by network policy")
	ErrUnreachable      = errors.New("dataplane: endpoint unreachable")
	ErrInvalidResponse  = errors.New("dataplane: invalid response from data plane")
	ErrUnauthorized     = errors.New("dataplane: data plane authentication failed")
)

// NetworkPolicy controls which resolved IP destinations the Data Plane connector
// is permitted to dial. By default (zero value), loopback, link-local, cloud
// metadata, and private RFC1918/RFC6598/ULA networks are all rejected.
type NetworkPolicy struct {
	AllowLoopback bool
	AllowedCIDRs  []*net.IPNet
	Resolver      func(ctx context.Context, host string) ([]net.IPAddr, error)
}

// ParseAllowedCIDRs parses comma-separated CIDR strings for explicit private Data Plane networks.
func ParseAllowedCIDRs(csv string) ([]*net.IPNet, error) {
	if strings.TrimSpace(csv) == "" {
		return nil, nil
	}
	parts := strings.Split(csv, ",")
	out := make([]*net.IPNet, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		_, ipNet, err := net.ParseCIDR(p)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", p, err)
		}
		out = append(out, ipNet)
	}
	return out, nil
}

var (
	_, cgnatNet, _    = net.ParseCIDR("100.64.0.0/10")
	_, awsMetaIPv6, _ = net.ParseCIDR("fd00:ec2::/32")
	cloudMetadataIPs  = []net.IP{net.ParseIP("169.254.169.254"), net.ParseIP("100.100.100.200")}
)

// ValidateEndpointURL enforces HTTP/HTTPS, non-empty host, and no embedded credentials.
func ValidateEndpointURL(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("%w: empty endpoint URL", ErrEndpointRejected)
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed URL", ErrEndpointRejected)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrEndpointRejected, u.Scheme)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded URL credentials are forbidden", ErrEndpointRejected)
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("%w: missing hostname", ErrEndpointRejected)
	}
	return u, nil
}

// ValidateIP enforces SSRF protections on a resolved destination IP.
func ValidateIP(ip net.IP, policy NetworkPolicy) error {
	if ip == nil {
		return fmt.Errorf("%w: nil IP address", ErrEndpointRejected)
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	// Unconditionally reject unspecified, multicast, link-local, and cloud metadata IPs.
	if ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return fmt.Errorf("%w: destination IP %s is forbidden", ErrEndpointRejected, ip.String())
	}
	for _, meta := range cloudMetadataIPs {
		if ip.Equal(meta) {
			return fmt.Errorf("%w: cloud metadata IP %s is forbidden", ErrEndpointRejected, ip.String())
		}
	}
	if awsMetaIPv6 != nil && awsMetaIPv6.Contains(ip) {
		return fmt.Errorf("%w: cloud metadata IPv6 %s is forbidden", ErrEndpointRejected, ip.String())
	}

	if ip.IsLoopback() {
		if policy.AllowLoopback || ipAllowedByCIDR(ip, policy.AllowedCIDRs) {
			return nil
		}
		return fmt.Errorf("%w: loopback destination %s is forbidden", ErrEndpointRejected, ip.String())
	}

	if ip.IsPrivate() || (cgnatNet != nil && cgnatNet.Contains(ip)) {
		if ipAllowedByCIDR(ip, policy.AllowedCIDRs) {
			return nil
		}
		return fmt.Errorf("%w: private network destination %s is not in allowlist", ErrEndpointRejected, ip.String())
	}

	return nil
}

func ipAllowedByCIDR(ip net.IP, cidrs []*net.IPNet) bool {
	for _, n := range cidrs {
		if n != nil && n.Contains(ip) {
			return true
		}
	}
	return false
}

// ValidateHostIPPolicy validates a hostname or literal IP against policy, resolving
// DNS when necessary so callers can enforce SSRF policy prior to storage or dialing.
func ValidateHostIPPolicy(ctx context.Context, host string, policy NetworkPolicy) error {
	host = strings.TrimSpace(host)
	if host == "" {
		return fmt.Errorf("%w: empty hostname", ErrEndpointRejected)
	}
	if parsed := net.ParseIP(host); parsed != nil {
		return ValidateIP(parsed, policy)
	}
	resolver := policy.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver.LookupIPAddr
	}
	ips, err := resolver(ctx, host)
	if err != nil || len(ips) == 0 {
		return fmt.Errorf("%w: DNS resolution failed for %q: %v", ErrUnreachable, host, err)
	}
	for _, ipAddr := range ips {
		if err := ValidateIP(ipAddr.IP, policy); err != nil {
			return err
		}
	}
	return nil
}

// SafeDialContext resolves DNS at dial time, validates every resolved IP against
// policy, and dials the validated IP literal directly to prevent DNS rebinding.
func SafeDialContext(policy NetworkPolicy, connectTimeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return safeDialContext(policy, connectTimeout)
}

// safeDialContext resolves DNS at dial time, validates every resolved IP against
// policy, and dials the validated IP literal directly to prevent DNS rebinding.
func safeDialContext(policy NetworkPolicy, connectTimeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	resolver := policy.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver.LookupIPAddr
	}
	dialer := &net.Dialer{Timeout: connectTimeout}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid address %q", ErrEndpointRejected, addr)
		}

		var ips []net.IPAddr
		if parsed := net.ParseIP(host); parsed != nil {
			ips = []net.IPAddr{{IP: parsed}}
		} else {
			ips, err = resolver(ctx, host)
			if err != nil || len(ips) == 0 {
				return nil, fmt.Errorf("%w: DNS resolution failed for %q: %v", ErrUnreachable, host, err)
			}
		}

		// Validate all resolved IPs before dialing any of them.
		for _, ipAddr := range ips {
			if err := ValidateIP(ipAddr.IP, policy); err != nil {
				return nil, err
			}
		}

		var lastErr error
		for _, ipAddr := range ips {
			target := net.JoinHostPort(ipAddr.IP.String(), port)
			conn, err := dialer.DialContext(ctx, network, target)
			if err == nil {
				return conn, nil
			}
			lastErr = err
		}
		return nil, fmt.Errorf("%w: %v", ErrUnreachable, lastErr)
	}
}
