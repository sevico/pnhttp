package pnhttp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"
)

// Only errors originating in lookup or TCP connection establishment carry
// this marker. TLS, request writes and response reads happen above this layer.
type dialError struct {
	stage string
	err   error
}

func (e *dialError) Error() string { return e.stage + ": " + e.err.Error() }
func (e *dialError) Unwrap() error { return e.err }

type routeDialer struct {
	source         netip.Addr
	resolver       *net.Resolver
	freshResolver  *net.Resolver
	dnsTimeout     time.Duration
	connectTimeout time.Duration
}

func systemDialer(cfg Config) *routeDialer {
	return &routeDialer{
		resolver:       net.DefaultResolver,
		dnsTimeout:     cfg.DNSTimeout,
		connectTimeout: cfg.ConnectTimeout,
	}
}

func newRouteDialer(route Route, cfg Config) (*routeDialer, error) {
	ip, err := netip.ParseAddr(route.SourceIP)
	if err != nil {
		return nil, fmt.Errorf("invalid source IP: %w", err)
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
		return nil, fmt.Errorf("source IP %s must be a unicast address", ip)
	}
	dnsServer := route.DNSServer
	if dnsServer != "" {
		server, err := netip.ParseAddrPort(dnsServer)
		if err != nil || server.Port() == 0 || server.Addr().Unmap().IsUnspecified() {
			return nil, fmt.Errorf("invalid DNS server %q, expected an IP and port", dnsServer)
		}
		serverIP := server.Addr().Unmap()
		if serverIP.Is4() != ip.Is4() {
			return nil, fmt.Errorf("DNS server %s and source %s use different address families", server, ip)
		}
		dnsServer = netip.AddrPortFrom(serverIP, server.Port()).String()
	}

	source := netip.AddrPortFrom(ip, 0)
	dialDNS := func(ctx context.Context, network, address string) (net.Conn, error) {
		var local net.Addr = net.TCPAddrFromAddrPort(source)
		if strings.HasPrefix(network, "udp") {
			local = net.UDPAddrFromAddrPort(source)
		}
		return (&net.Dialer{LocalAddr: local}).DialContext(ctx, network, address)
	}
	normal := dnsDialFunc(dialDNS)
	var fresh dnsDialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dialDNS(ctx, network, address)
		if err == nil {
			// Stop an outstanding DNS read when the probe is canceled.
			// net.Resolver releases its exchange context after closing the connection.
			context.AfterFunc(ctx, func() { conn.Close() })
		}
		return conn, err
	}
	if cfg.DNSCache != nil {
		cache, err := newDNSCache(*cfg.DNSCache)
		if err != nil {
			return nil, err
		}
		normal, fresh = cache.dial(normal, false), cache.dial(fresh, true)
	}
	resolver := func(dial dnsDialFunc) *net.Resolver {
		return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if dnsServer != "" {
				address = dnsServer
			}
			return dial(ctx, network, address)
		}}
	}
	return &routeDialer{
		source:         ip,
		resolver:       resolver(normal),
		freshResolver:  resolver(fresh),
		dnsTimeout:     cfg.DNSTimeout,
		connectTimeout: cfg.ConnectTimeout,
	}, nil
}

func (d *routeDialer) resolve(ctx context.Context, host string, resolver *net.Resolver) ([]netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip.Unmap()}, nil
	}
	family := "ip"
	if d.source.Is4() {
		family = "ip4"
	} else if d.source.Is6() {
		family = "ip6"
	}
	lookupCtx, cancel := context.WithTimeout(ctx, d.dnsTimeout)
	defer cancel()
	return resolver.LookupNetIP(lookupCtx, family, host)
}

func (d *routeDialer) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.dial(ctx, network, address, d.resolver)
}

func (d *routeDialer) probe(ctx context.Context, target string) error {
	conn, err := d.dial(ctx, "tcp", target, d.freshResolver)
	if err == nil {
		conn.Close()
	}
	return err
}

// A bind to an ephemeral local UDP port checks the exact source, including
// valid loopback aliases. Errors such as file descriptor exhaustion are inconclusive.
func (d *routeDialer) sourceBindError() error {
	local := net.UDPAddrFromAddrPort(netip.AddrPortFrom(d.source, 0))
	conn, err := net.ListenUDP("udp", local)
	if err == nil {
		conn.Close()
	}
	return err
}

func (d *routeDialer) dial(ctx context.Context, network, address string, resolver *net.Resolver) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ips, err := d.resolve(ctx, host, resolver)
	if err != nil {
		return nil, &dialError{stage: "DNS lookup", err: err}
	}

	dialer := net.Dialer{}
	if d.source.IsValid() {
		dialer.LocalAddr = net.TCPAddrFromAddrPort(netip.AddrPortFrom(d.source, 0))
	}
	connectCtx, cancel := context.WithTimeout(ctx, d.connectTimeout)
	defer cancel()
	deadline, _ := connectCtx.Deadline()
	var failures []error
	for i, ip := range ips {
		ip = ip.Unmap()
		if d.source.IsValid() && ip.Is4() != d.source.Is4() {
			continue
		}
		// Give the remaining DNS answers a chance if one address is silent.
		dialer.Timeout = time.Until(deadline) / time.Duration(len(ips)-i)
		conn, err := dialer.DialContext(connectCtx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
		failures = append(failures, err)
		if connectCtx.Err() != nil {
			break
		}
	}
	if len(failures) == 0 {
		failures = append(failures, fmt.Errorf("no compatible address for %s", host))
	}
	return nil, &dialError{stage: "TCP dial", err: errors.Join(failures...)}
}
