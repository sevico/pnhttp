package pnhttp_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sevico/pnhttp"
)

// A local UDP nameserver lets the tests observe the source of the DNS packet,
// choose different answers per route, or drop a query to exercise a timeout.
func listenDNS(t *testing.T, lookup func(netip.Addr) (netip.Addr, bool)) string {
	t.Helper()
	return listenDNSPackets(t, func(peer netip.Addr, query []byte) []byte {
		ip, reply := lookup(peer)
		if !reply {
			return nil
		}
		return dnsResponse(query, 30, ip)
	})
}

func listenDNSPackets(t *testing.T, reply func(netip.Addr, []byte) []byte) string {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 2048)
		for {
			n, peer, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if packet := reply(peer.Addr().Unmap(), buf[:n]); packet != nil {
				_, _ = conn.WriteToUDPAddrPort(packet, peer)
			}
		}
	}()
	t.Cleanup(func() {
		conn.Close()
		<-done
	})
	return conn.LocalAddr().String()
}

// Copy the question and emit matching addresses, or NXDOMAIN for an invalid IP.
func dnsResponse(query []byte, ttl uint32, ips ...netip.Addr) []byte {
	if len(query) < 12 || binary.BigEndian.Uint16(query[4:6]) != 1 {
		return nil
	}
	end := 12
	for end < len(query) && query[end] != 0 {
		end += 1 + int(query[end])
	}
	end += 5 // Root label, QTYPE, QCLASS.
	if end > len(query) {
		return nil
	}
	resp := slices.Clone(query[:end])
	binary.BigEndian.PutUint16(resp[2:4], 0x8180)
	clear(resp[6:12]) // The query may contain an EDNS additional record.
	if len(ips) == 1 && !ips[0].IsValid() {
		resp[3] |= 3
		return resp
	}
	qtype := binary.BigEndian.Uint16(resp[end-4 : end-2])
	var count uint16
	for _, ip := range ips {
		if (qtype == 1 && ip.Is4()) || (qtype == 28 && ip.Is6()) {
			count++
			resp = append(resp, 0xc0, 0x0c) // NAME points to the question.
			resp = binary.BigEndian.AppendUint16(resp, qtype)
			resp = binary.BigEndian.AppendUint16(resp, 1)
			resp = binary.BigEndian.AppendUint32(resp, ttl)
			resp = binary.BigEndian.AppendUint16(resp, uint16(len(ip.AsSlice())))
			resp = append(resp, ip.AsSlice()...)
		}
	}
	binary.BigEndian.PutUint16(resp[6:8], count)
	return resp
}

func withHost(t *testing.T, serverURL, host string) *url.URL {
	t.Helper()
	u, err := url.Parse(serverURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = net.JoinHostPort(host, u.Port())
	return u
}

func TestTCPFallbackDeliversPOSTOnce(t *testing.T) {
	const payload = "{\"job\":\"one\"}"
	var delivered atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != payload || r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request %s, body=%q, err=%v", r.Method, body, err)
		}
		fmt.Fprint(w, r.RemoteAddr)
	}))
	t.Cleanup(s.Close)
	ns := listenDNS(t, func(peer netip.Addr) (netip.Addr, bool) {
		if peer.String() == "127.0.0.2" {
			// Same port, different loopback address, no HTTP listener.
			return netip.MustParseAddr("127.0.0.42"), true
		}
		return netip.MustParseAddr("127.0.0.1"), true
	})
	var attempts []pnhttp.Attempt
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns},
			{Name: "b", SourceIP: "127.0.0.3", DNSServer: ns},
		},
		TryNextRoute: true,
		OnAttempt:    func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
	})
	resp, err := client.Post(withHost(t, s.URL, "post.pnhttp.test.").String(), "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	peer, err := io.ReadAll(resp.Body)
	var opErr *net.OpError
	if err != nil || delivered.Load() != 1 || len(attempts) != 2 || !errors.As(attempts[0].Err, &opErr) {
		t.Fatalf("delivered=%d, attempts=%+v, read err=%v", delivered.Load(), attempts, err)
	}
	last := attempts[1]
	if last.Route != "b" || !last.Fallback || last.Err != nil || last.LocalAddr != string(peer) || !strings.HasPrefix(string(peer), "127.0.0.3:") {
		t.Fatalf("unexpected peer %q, attempts %+v", peer, attempts)
	}
}

func TestDNSCacheOnIndependentSourceRoutes(t *testing.T) {
	api := newEchoServer(t)
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%t", enabled), func(t *testing.T) {
			var a, b atomic.Int32
			ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
				switch src.String() {
				case "127.0.0.2":
					a.Add(1)
				case "127.0.0.3":
					b.Add(1)
				default:
					t.Errorf("unexpected DNS source %v", src)
				}
				return netip.MustParseAddr("127.0.0.1"), true
			})
			cfg := pnhttp.Config{
				Routes:            []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "B", SourceIP: "127.0.0.3", DNSServer: ns}},
				DisableKeepAlives: true,
			}
			if enabled {
				cfg.DNSCache = &pnhttp.DNSCacheConfig{}
			}
			client := newClient(t, cfg)
			target := withHost(t, api.URL, "routes.pnhttp.test.").String()
			for _, route := range []string{"A", "A", "B", "B"} {
				if _, err := get(pnhttp.WithRoute(context.Background(), route), client, target); err != nil {
					t.Fatal(err)
				}
			}
			count := int32(2)
			if enabled {
				count = 1
			}
			if a.Load() != count || b.Load() != count {
				t.Fatalf("DNS A=%d B=%d want %d each", a.Load(), b.Load(), count)
			}
		})
	}
}

func TestRouteDNSAndHTTPSIdentity(t *testing.T) {
	const host = "pnhttp-test.example.com"
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s %s %s %d", r.RemoteAddr, r.Host, r.TLS.ServerName, r.ProtoMajor)
	}))
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	var dnsPeers sync.Map
	primaryDNS := listenDNS(t, func(peer netip.Addr) (netip.Addr, bool) {
		dnsPeers.Store("a", peer.String())
		return netip.Addr{}, true
	})
	backupDNS := listenDNS(t, func(peer netip.Addr) (netip.Addr, bool) {
		dnsPeers.Store("b", peer.String())
		return netip.MustParseAddr("127.0.0.1"), true
	})
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	var attempts []pnhttp.Attempt
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "a", SourceIP: "127.0.0.2", DNSServer: primaryDNS},
			{Name: "b", SourceIP: "127.0.0.3", DNSServer: backupDNS},
		},
		TryNextRoute: true, TLSClientConfig: &tls.Config{RootCAs: roots},
		OnAttempt: func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
	})
	target := withHost(t, s.URL, host)
	got, err := get(context.Background(), client, target.String())
	if err != nil {
		t.Fatal(err)
	}
	var dnsErr *net.DNSError
	if len(attempts) != 2 || !errors.As(attempts[0].Err, &dnsErr) || attempts[1].Route != "b" || !attempts[1].Fallback {
		t.Fatalf("unexpected HTTPS attempts %+v", attempts)
	}
	if want := fmt.Sprintf("%s %s %s 2", attempts[1].LocalAddr, target.Host, host); got != want {
		t.Fatalf("unexpected HTTPS identity %q, want %q", got, want)
	}
	for route, want := range map[string]string{"a": "127.0.0.2", "b": "127.0.0.3"} {
		if peer, _ := dnsPeers.Load(route); peer != want {
			t.Errorf("DNS server %s saw %v, want %s", route, peer, want)
		}
	}
	gotAgain, err := get(pnhttp.WithRoute(context.Background(), "b"), client, target.String())
	if err != nil || gotAgain != got || len(attempts) != 3 || !attempts[2].Reused {
		t.Fatalf("HTTP/2 pool reuse: %q, attempts=%+v, err=%v", gotAgain, attempts, err)
	}
}

func TestTLSFailureIsFinal(t *testing.T) {
	s := httptest.NewUnstartedServer(http.NotFoundHandler())
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.StartTLS()
	t.Cleanup(s.Close)
	calls := 0
	var queries atomic.Int32
	ns := listenDNS(t, func(netip.Addr) (netip.Addr, bool) {
		queries.Add(1)
		return netip.MustParseAddr("127.0.0.1"), true
	})
	client := newClient(t, pnhttp.Config{
		Routes:   []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "b", SourceIP: "127.0.0.3", DNSServer: ns}},
		DNSCache: &pnhttp.DNSCacheConfig{}, TryNextRoute: true, FallbackToSystem: true,
		TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool()},
		OnAttempt:       func(context.Context, pnhttp.Attempt) { calls++ },
	})
	target := withHost(t, s.URL, "example.com.").String()
	for i, ctx := range []context.Context{pnhttp.WithRoute(context.Background(), "a"), context.Background()} {
		_, err := get(ctx, client, target)
		var certErr x509.UnknownAuthorityError
		if !errors.As(err, &certErr) || calls != i+1 || queries.Load() != 1 {
			t.Fatalf("attempts=%d DNS=%d TLS error=%v", calls, queries.Load(), err)
		}
	}
}

func TestDNSPhaseTimeoutCanFallBack(t *testing.T) {
	s := newEchoServer(t)
	ns := listenDNS(t, func(peer netip.Addr) (netip.Addr, bool) {
		return netip.MustParseAddr("127.0.0.1"), peer.String() == "127.0.0.3"
	})
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns},
			{Name: "b", SourceIP: "127.0.0.3", DNSServer: ns},
		},
		TryNextRoute: true, DNSTimeout: 100 * time.Millisecond,
	})
	got, err := get(context.Background(), client, withHost(t, s.URL, "quiet.pnhttp.test.").String())
	if err != nil || !strings.HasPrefix(got, "127.0.0.3:") {
		t.Fatalf("got peer %q, err=%v", got, err)
	}
}

func TestAllAttemptsShareDeadlineAndCancellation(t *testing.T) {
	for _, mode := range []string{"client timeout", "request deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			secondQuery := make(chan struct{}, 1)
			ns := listenDNS(t, func(peer netip.Addr) (netip.Addr, bool) {
				if peer.String() == "127.0.0.2" {
					if mode != "cancel" {
						// Use some of the shared budget on the first route.
						time.Sleep(75 * time.Millisecond)
					}
					return netip.Addr{}, true // NXDOMAIN on the first route.
				}
				select {
				case secondQuery <- struct{}{}:
				default:
				}
				return netip.Addr{}, false // Hold the second route in DNS.
			})
			var routes []string
			var deadlines []time.Time
			client := newClient(t, pnhttp.Config{
				Routes: []pnhttp.Route{
					{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns},
					{Name: "b", SourceIP: "127.0.0.3", DNSServer: ns},
					{Name: "c", SourceIP: "127.0.0.4", DNSServer: ns},
				},
				TryNextRoute: true,
				OnAttempt: func(ctx context.Context, a pnhttp.Attempt) {
					routes = append(routes, a.Route)
					deadline, _ := ctx.Deadline()
					deadlines = append(deadlines, deadline)
				},
			})
			var ctx context.Context
			var cancel context.CancelFunc
			if mode == "request deadline" {
				ctx, cancel = context.WithTimeout(context.Background(), 350*time.Millisecond)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			if mode == "client timeout" {
				client.Timeout = 350 * time.Millisecond
			}
			result := make(chan error, 1)
			go func() {
				_, err := get(ctx, client, "http://budget.pnhttp.test./")
				result <- err
			}()
			select {
			case <-secondQuery:
			case <-time.After(2 * time.Second):
				t.Fatal("second DNS request did not arrive")
			}
			if mode == "cancel" {
				cancel()
			}
			select {
			case err := <-result:
				switch mode {
				case "client timeout":
					var timeout net.Error
					if !errors.As(err, &timeout) || !timeout.Timeout() {
						t.Fatalf("expected an HTTP client timeout, got %v", err)
					}
				case "request deadline":
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("expected request deadline, got %v", err)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("expected request cancellation, got %v", err)
					}
				}
			case <-time.After(2 * time.Second):
				t.Fatal("request outlived its budget")
			}
			if !slices.Equal(routes, []string{"a", "b"}) || deadlines[0].IsZero() || !deadlines[0].Equal(deadlines[1]) {
				t.Fatalf("route attempts %v, deadlines %v", routes, deadlines)
			}
		})
	}
}
