package pnhttp_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sevico/pnhttp"
)

func TestCachedDialRefreshBeforeRouteFallback(t *testing.T) {
	for _, changed := range []bool{true, false} {
		t.Run(fmt.Sprintf("changed=%t", changed), func(t *testing.T) {
			var posts, aQueries, bQueries atomic.Int32
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != "once" {
						t.Errorf("POST body=%q err=%v", body, err)
					}
				}
				fmt.Fprint(w, r.RemoteAddr)
			}))
			defer api.Close()
			oldIP := netip.MustParseAddr("127.0.0.42")
			newIP := netip.MustParseAddr("127.0.0.1")
			ns := listenDNSPackets(t, func(peer netip.Addr, q []byte) []byte {
				switch peer.String() {
				case "127.0.0.2":
					if n := aQueries.Add(1); changed && n > 1 {
						return dnsResponse(q, 30, oldIP, newIP)
					}
					return dnsResponse(q, 30, oldIP)
				case "127.0.0.3":
					bQueries.Add(1)
					return dnsResponse(q, 30, newIP)
				default:
					t.Errorf("unexpected DNS source %v", peer)
					return nil
				}
			})
			var routes []string
			cfg := pnhttp.Config{
				Routes: []pnhttp.Route{
					{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns},
					{Name: "B", SourceIP: "127.0.0.3", DNSServer: ns},
				},
				DNSCache: &pnhttp.DNSCacheConfig{}, DisableKeepAlives: true, TryNextRoute: true,
				OnAttempt: func(_ context.Context, a pnhttp.Attempt) { routes = append(routes, a.Route) },
			}
			client := newClient(t, cfg)
			target := withHost(t, api.URL, "refresh.pnhttp.test.")
			pinned := pnhttp.WithRoute(context.Background(), "A")
			if _, err := get(pinned, client, target.String()); err == nil || aQueries.Load() != 1 {
				t.Fatalf("cold lookup: err=%v queries=%d", err, aQueries.Load())
			}
			routes = nil
			var oldDials atomic.Int32
			ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
				ConnectStart: func(_, addr string) {
					if addr == net.JoinHostPort(oldIP.String(), target.Port()) {
						oldDials.Add(1)
					}
				},
			})
			var body io.Reader = strings.NewReader("once")
			if changed {
				body = io.NopCloser(body) // A streaming POST with no GetBody.
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), body)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			wantRoutes, wantPeer, wantB := []string{"A"}, "127.0.0.2:", int32(0)
			if !changed {
				wantRoutes, wantPeer, wantB = []string{"A", "B"}, "127.0.0.3:", 1
			}
			if err != nil || !strings.HasPrefix(string(peer), wantPeer) || !slices.Equal(routes, wantRoutes) ||
				posts.Load() != 1 || oldDials.Load() != 1 || aQueries.Load() != 2 || bQueries.Load() != wantB {
				t.Fatalf("peer=%q err=%v routes=%v POSTs=%d old dials=%d DNS A=%d B=%d",
					peer, err, routes, posts.Load(), oldDials.Load(), aQueries.Load(), bQueries.Load())
			}
			// The refreshed A answer contains one unreachable and one reachable
			// IP. A subsequent fresh TCP connection must use that cached set.
			if changed {
				if _, err := get(pinned, client, target.String()); err != nil || aQueries.Load() != 2 {
					t.Fatalf("second address in cache: err=%v DNS=%d", err, aQueries.Load())
				}
			}
		})
	}
}

func TestExplicitAddressAgeWithRealDNS(t *testing.T) {
	api := newEchoServer(t)
	var changed atomic.Bool
	var normal, long atomic.Int32
	ns := listenDNSPackets(t, func(src netip.Addr, q []byte) []byte {
		if src.String() == "127.0.0.2" {
			normal.Add(1)
		} else {
			long.Add(1)
		}
		if changed.Load() {
			return dnsResponse(q, 0, netip.Addr{}) // NXDOMAIN
		}
		return dnsResponse(q, 1, netip.MustParseAddr("127.0.0.1"))
	})
	makeClient := func(source string, age time.Duration) *http.Client {
		return newClient(t, pnhttp.Config{
			Routes:   []pnhttp.Route{{Name: "A", SourceIP: source, DNSServer: ns}},
			DNSCache: &pnhttp.DNSCacheConfig{MaxTTL: time.Second, MaxAddressAge: age}, DisableKeepAlives: true,
		})
	}
	strict, reuse := makeClient("127.0.0.2", 0), makeClient("127.0.0.3", 2*time.Second)
	target := withHost(t, api.URL, "age.pnhttp.test.").String()
	check := func(client *http.Client, wantFound bool) {
		t.Helper()
		_, err := get(context.Background(), client, target)
		var dnsErr *net.DNSError
		if wantFound && err != nil || !wantFound && (!errors.As(err, &dnsErr) || !dnsErr.IsNotFound) {
			t.Fatalf("want found=%t, err=%v", wantFound, err)
		}
	}
	check(strict, true)
	check(reuse, true)
	changed.Store(true)
	time.Sleep(1100 * time.Millisecond)
	check(strict, false)
	check(reuse, true)
	time.Sleep(1100 * time.Millisecond)
	check(reuse, false) // The successful cache hit did not renew the two seconds.
	if normal.Load() != 2 || long.Load() != 2 {
		t.Fatalf("DNS queries: normal=%d extended=%d", normal.Load(), long.Load())
	}
}

func TestConcurrentCachedFailuresShareRefresh(t *testing.T) {
	api := newEchoServer(t)
	old := netip.MustParseAddr("127.0.0.42")
	var queries atomic.Int32
	refreshStarted, allowDNS := make(chan struct{}), make(chan struct{})
	releaseDNS := sync.OnceFunc(func() { close(allowDNS) })
	defer releaseDNS()
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		switch queries.Add(1) {
		case 1:
			return old, true
		case 2:
			close(refreshStarted)
			<-allowDNS
		}
		return netip.MustParseAddr("127.0.0.1"), true
	})
	client := newClient(t, pnhttp.Config{
		Routes:   []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}},
		DNSCache: &pnhttp.DNSCacheConfig{}, DisableKeepAlives: true,
	})
	target := withHost(t, api.URL, "shared.pnhttp.test.")
	if _, err := get(context.Background(), client, target.String()); err == nil || queries.Load() != 1 {
		t.Fatalf("warm cache: err=%v DNS=%d", err, queries.Load())
	}
	const n = 12
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	results := make(chan error, n)
	run := func(c context.Context, out chan<- error) {
		_, err := get(c, client, target.String())
		out <- err
	}
	go run(ctx, results)
	select {
	case <-refreshStarted:
	case <-ctx.Done():
		t.Fatal("refresh did not reach DNS")
	}
	started, allowDial := make(chan struct{}, n), make(chan struct{})
	releaseDials := sync.OnceFunc(func() { close(allowDial) })
	defer releaseDials()
	oldAddr := net.JoinHostPort(old.String(), target.Port())
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{ConnectStart: func(_, addr string) {
		if addr == oldAddr {
			started <- struct{}{}
			<-allowDial
		}
	}})
	first, stopFirst := context.WithCancel(ctx)
	defer stopFirst()
	canceled := make(chan error, 1)
	go run(first, canceled)
	for i := 2; i < n; i++ {
		go run(ctx, results)
	}
	for i := 1; i < n; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("requests did not reach the cached IP")
		}
	}
	releaseDials()
	stopFirst()
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter: %v", err)
	}
	releaseDNS()
	for i := 1; i < n; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if queries.Load() != 2 {
		t.Fatalf("expected one cold DNS lookup and one shared refresh, got %d", queries.Load())
	}
}

func TestFailureRefreshClearsLongLivedAnswer(t *testing.T) {
	for _, answer := range []string{"zero TTL", "NXDOMAIN", "no addresses"} {
		t.Run(answer, func(t *testing.T) {
			api := newEchoServer(t)
			var queries atomic.Int32
			good, old := netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("127.0.0.42")
			ns := listenDNSPackets(t, func(_ netip.Addr, q []byte) []byte {
				switch queries.Add(1) {
				case 1:
					return dnsResponse(q, 30, old)
				case 2:
					switch answer {
					case "zero TTL":
						return dnsResponse(q, 0, good)
					case "NXDOMAIN":
						return dnsResponse(q, 0, netip.Addr{})
					default:
						return dnsResponse(q, 30)
					}
				}
				return dnsResponse(q, 30, good)
			})
			client := newClient(t, pnhttp.Config{
				Routes:   []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}},
				DNSCache: &pnhttp.DNSCacheConfig{MaxAddressAge: time.Hour}, DisableKeepAlives: true,
			})
			target := withHost(t, api.URL, "invalidate.pnhttp.test.")
			if _, err := get(context.Background(), client, target.String()); err == nil || queries.Load() != 1 {
				t.Fatalf("cold dial: err=%v DNS=%d", err, queries.Load())
			}
			_, err := get(context.Background(), client, target.String())
			var dnsErr *net.DNSError
			if answer == "zero TTL" && err != nil || answer != "zero TTL" && (!errors.As(err, &dnsErr) || !dnsErr.IsNotFound) {
				t.Fatalf("refresh: %v", err)
			}
			var staleDials atomic.Int32
			ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{ConnectStart: func(_, addr string) {
				if addr == net.JoinHostPort(old.String(), target.Port()) {
					staleDials.Add(1)
				}
			}})
			if _, err := get(ctx, client, target.String()); err != nil || queries.Load() != 3 || staleDials.Load() != 0 {
				t.Fatalf("after invalidation: err=%v DNS=%d stale dials=%d", err, queries.Load(), staleDials.Load())
			}
		})
	}
}

func TestCachedDialRefreshHonorsRequestDeadline(t *testing.T) {
	api := newEchoServer(t)
	var a, b atomic.Int32
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		if src.String() == "127.0.0.2" {
			return netip.MustParseAddr("127.0.0.42"), a.Add(1) == 1 // Drop the refresh.
		}
		b.Add(1)
		return netip.MustParseAddr("127.0.0.1"), true
	})
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns},
			{Name: "B", SourceIP: "127.0.0.3", DNSServer: ns},
		},
		DNSCache: &pnhttp.DNSCacheConfig{}, TryNextRoute: true, DNSTimeout: 2 * time.Second,
	})
	target := withHost(t, api.URL, "budget-refresh.pnhttp.test.").String()
	if _, err := get(pnhttp.WithRoute(context.Background(), "A"), client, target); err == nil {
		t.Fatal("cold dial unexpectedly succeeded")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := get(ctx, client, target); !errors.Is(err, context.DeadlineExceeded) || a.Load() != 2 || b.Load() != 0 {
		t.Fatalf("deadline: err=%v DNS A=%d B=%d", err, a.Load(), b.Load())
	}
}
