package pnhttp_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sevico/pnhttp"
)

func newClient(t *testing.T, cfg pnhttp.Config) *http.Client {
	t.Helper()
	transport, err := pnhttp.NewTransport(cfg)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func newEchoServer(t *testing.T) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.RemoteAddr)
	}))
	t.Cleanup(s.Close)
	return s
}

func get(ctx context.Context, client *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

func TestPerRequestWeightAndPoolIsolation(t *testing.T) {
	s := newEchoServer(t)
	var event pnhttp.Attempt
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "a", SourceIP: "127.0.0.2", Weight: 2},
			{Name: "b", SourceIP: "127.0.0.3", Weight: 1},
		},
		OnAttempt: func(_ context.Context, a pnhttp.Attempt) { event = a },
	})
	ports := make(map[string]string)
	ips := map[string]string{"a": "127.0.0.2", "b": "127.0.0.3"}
	check := func(ctx context.Context, route string) {
		t.Helper()
		peer, err := get(ctx, client, s.URL)
		if err != nil {
			t.Fatal(err)
		}
		ip, port, err := net.SplitHostPort(peer)
		if err != nil || ip != ips[route] || event.Route != route || event.LocalAddr != peer || event.Fallback {
			t.Fatalf("want route %s (%s), server saw %q, attempt %+v", route, ips[route], peer, event)
		}
		previous, seen := ports[route]
		if event.Reused != seen || (seen && port != previous) {
			t.Fatalf("route %s pool reuse: port=%s previous=%s attempt=%+v", route, port, previous, event)
		}
		ports[route] = port
	}
	ctx := context.Background()
	check(ctx, "a")
	check(pnhttp.WithRoute(ctx, "b"), "b")
	for _, route := range []string{"b", "a", "a", "b", "a"} {
		check(ctx, route)
	}
	client.CloseIdleConnections()
	clear(ports)
	check(ctx, "a")
}

func TestFallbackPolicies(t *testing.T) {
	s := newEchoServer(t)
	for _, tc := range []struct {
		name   string
		pin    string
		next   bool
		system bool
		routes []string
		wantIP string
	}{
		{name: "weighted defaults", routes: []string{"bad"}},
		{name: "weighted alternate", next: true, routes: []string{"bad", "good"}, wantIP: "127.0.0.2"},
		{name: "alternates before system", next: true, system: true, routes: []string{"bad", "good"}, wantIP: "127.0.0.2"},
		{name: "weighted system only", system: true, routes: []string{"bad", ""}, wantIP: "127.0.0.1"},
		{name: "pin ignores alternates", pin: "bad", next: true, routes: []string{"bad"}},
		{name: "pin permits explicit system", pin: "bad", next: true, system: true, routes: []string{"bad", ""}, wantIP: "127.0.0.1"},
		{name: "unknown pin", pin: "missing", next: true, system: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts []string
			client := newClient(t, pnhttp.Config{
				Routes: []pnhttp.Route{
					{Name: "bad", SourceIP: "::1"}, // Cannot reach the IPv4 literal.
					{Name: "good", SourceIP: "127.0.0.2"},
				},
				TryNextRoute: tc.next, FallbackToSystem: tc.system,
				OnAttempt: func(_ context.Context, a pnhttp.Attempt) {
					if a.Fallback != (len(attempts) > 0) {
						t.Errorf("unexpected fallback flag %+v", a)
					}
					attempts = append(attempts, a.Route)
				},
			})
			ctx := context.Background()
			if tc.pin != "" {
				ctx = pnhttp.WithRoute(ctx, tc.pin)
			}
			peer, err := get(ctx, client, s.URL)
			if (err == nil) != (tc.wantIP != "") || !slices.Equal(tc.routes, attempts) {
				t.Fatalf("attempts %q, peer %q, err %v", attempts, peer, err)
			}
			if tc.wantIP != "" {
				ip, _, err := net.SplitHostPort(peer)
				if err != nil || ip != tc.wantIP {
					t.Fatalf("peer %q, want source IP %s", peer, tc.wantIP)
				}
			}
		})
	}
}

func TestSystemFallbackHasIndependentPool(t *testing.T) {
	s := newEchoServer(t)
	var attempts []pnhttp.Attempt
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "bad", SourceIP: "::1"},
			{Name: "good", SourceIP: "127.0.0.2"},
		},
		FallbackToSystem: true,
		OnAttempt:        func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
	})
	for _, pin := range []string{"bad", "good", "bad", "good"} {
		if _, err := get(pnhttp.WithRoute(context.Background(), pin), client, s.URL); err != nil {
			t.Fatal(err)
		}
	}
	var names []string
	var reused []bool
	for _, a := range attempts {
		names = append(names, a.Route)
		reused = append(reused, a.Reused)
	}
	if !slices.Equal(names, []string{"bad", "", "good", "bad", "", "good"}) ||
		!slices.Equal(reused, []bool{false, false, false, false, true, true}) {
		t.Fatalf("unexpected pool use %+v", attempts)
	}
}

func TestIPv6Source(t *testing.T) {
	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.RemoteAddr)
	})}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })
	client := newClient(t, pnhttp.Config{Routes: []pnhttp.Route{{Name: "v6", SourceIP: "::1"}}})
	peer, err := get(context.Background(), client, "http://"+listener.Addr().String())
	addr, _, splitErr := net.SplitHostPort(peer)
	if err != nil || splitErr != nil || addr != "::1" {
		t.Fatalf("IPv6 peer=%q err=%v splitErr=%v", peer, err, splitErr)
	}
}

func TestConcurrentRequestsKeepWeights(t *testing.T) {
	s := newEchoServer(t)
	client := newClient(t, pnhttp.Config{Routes: []pnhttp.Route{
		{Name: "a", SourceIP: "127.0.0.2", Weight: 3},
		{Name: "b", SourceIP: "127.0.0.3", Weight: 1},
	}})
	var mu sync.Mutex
	counts := map[string]int{}
	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			peer, err := get(context.Background(), client, s.URL)
			if err != nil {
				t.Error(err)
				return
			}
			ip, _, err := net.SplitHostPort(peer)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			counts[ip]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	if counts["127.0.0.2"] != 30 || counts["127.0.0.3"] != 10 {
		t.Fatalf("server-side source counts %v", counts)
	}
}

func TestHTTPResponseAndPostWriteFailureDoNotSwitchRoutes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close bool
	}{
		{name: "HTTP 503"},
		{name: "peer closes after receiving POST", close: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var delivered atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					return // Warm the DNS cache before the POST.
				}
				_, _ = io.Copy(io.Discard, r.Body)
				delivered.Add(1)
				if tc.close {
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					conn.Close()
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			t.Cleanup(s.Close)
			var calls int
			var queries atomic.Int32
			ns := listenDNS(t, func(netip.Addr) (netip.Addr, bool) {
				queries.Add(1)
				return netip.MustParseAddr("127.0.0.1"), true
			})
			client := newClient(t, pnhttp.Config{
				Routes:   []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "b", SourceIP: "127.0.0.3", DNSServer: ns}},
				DNSCache: &pnhttp.DNSCacheConfig{}, DisableKeepAlives: true,
				TryNextRoute: true, FallbackToSystem: true,
				OnAttempt: func(context.Context, pnhttp.Attempt) { calls++ },
			})
			target := withHost(t, s.URL, "post.pnhttp.test.").String()
			if _, err := get(pnhttp.WithRoute(context.Background(), "a"), client, target); err != nil {
				t.Fatal(err)
			}
			calls = 0
			resp, err := client.Post(target, "text/plain", strings.NewReader("single delivery"))
			if tc.close {
				if err == nil {
					resp.Body.Close()
					t.Fatal("expected a response read error")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusServiceUnavailable {
					t.Fatal(resp.Status)
				}
			}
			if n := delivered.Load(); n != 1 || calls != 1 || queries.Load() != 1 {
				t.Fatalf("delivered=%d attempts=%d DNS=%d", n, calls, queries.Load())
			}
		})
	}
}

func TestFailedRedialAfterReuseStaysOnOriginalRoute(t *testing.T) {
	var delivered atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/warm" {
			fmt.Fprint(w, "warm")
			return
		}
		delivered.Add(1)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	t.Cleanup(s.Close)
	var attempts []pnhttp.Attempt
	var queries atomic.Int32
	ns := listenDNS(t, func(netip.Addr) (netip.Addr, bool) {
		queries.Add(1)
		return netip.MustParseAddr("127.0.0.1"), true
	})
	client := newClient(t, pnhttp.Config{
		Routes:   []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "b", SourceIP: "127.0.0.3", DNSServer: ns}},
		DNSCache: &pnhttp.DNSCacheConfig{}, TryNextRoute: true, FallbackToSystem: true,
		OnAttempt: func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
	})
	target := withHost(t, s.URL, "redial.pnhttp.test.").String()
	if _, err := get(pnhttp.WithRoute(context.Background(), "a"), client, target+"/warm"); err != nil {
		t.Fatal(err)
	}
	// The existing connection still accepts a request. net/http retries the
	// idempotent GET on this same route after EOF, then gets a TCP refusal.
	if err := s.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := get(context.Background(), client, target+"/observed")
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "dial" || delivered.Load() != 1 {
		t.Fatalf("expected one delivery followed by a failed TCP redial, deliveries=%d err=%v", delivered.Load(), err)
	}
	if len(attempts) != 2 || attempts[1].Route != "a" || !attempts[1].Reused || attempts[1].Fallback || queries.Load() != 1 {
		t.Fatalf("unexpected attempts %+v, DNS=%d", attempts, queries.Load())
	}
}

type trackedBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *trackedBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestBodyReopenFailureAndUnknownRoute(t *testing.T) {
	s := newEchoServer(t)
	reopenErr := errors.New("body unavailable")
	for _, scenario := range []string{"no GetBody", "GetBody fails", "unknown pin"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			client := newClient(t, pnhttp.Config{
				Routes:       []pnhttp.Route{{Name: "bad", SourceIP: "::1"}, {Name: "good", SourceIP: "127.0.0.2"}},
				TryNextRoute: true, FallbackToSystem: true,
				OnAttempt: func(context.Context, pnhttp.Attempt) { calls++ },
			})
			body := &trackedBody{Reader: strings.NewReader("body")}
			req, err := http.NewRequest(http.MethodPost, s.URL, body)
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			switch scenario {
			case "GetBody fails":
				req.GetBody = func() (io.ReadCloser, error) { return nil, reopenErr }
			case "unknown pin":
				req = req.WithContext(pnhttp.WithRoute(req.Context(), "missing"))
				wantCalls = 0
			}
			resp, err := client.Do(req)
			if err == nil {
				resp.Body.Close()
				t.Fatal("expected failure")
			}
			if scenario == "GetBody fails" && !errors.Is(err, reopenErr) {
				t.Fatalf("missing GetBody error: %v", err)
			}
			if !body.closed.Load() || calls != wantCalls {
				t.Fatalf("closed=%v calls=%d err=%v", body.closed.Load(), calls, err)
			}
		})
	}
}

func TestConfigurationValidation(t *testing.T) {
	valid := pnhttp.Route{Name: "a", SourceIP: "127.0.0.2"}
	for _, cfg := range []pnhttp.Config{
		{},
		{Routes: []pnhttp.Route{valid, valid}},
		{Routes: []pnhttp.Route{{SourceIP: "127.0.0.2"}}},
		{Routes: []pnhttp.Route{{Name: "a", SourceIP: "example.com"}}},
		{Routes: []pnhttp.Route{{Name: "a", SourceIP: "0.0.0.0"}}},
		{Routes: []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", Weight: -1}}},
		{Routes: []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", DNSServer: "localhost:53"}}},
		{Routes: []pnhttp.Route{{Name: "a", SourceIP: "127.0.0.2", DNSServer: "[::1]:53"}}},
		{Routes: []pnhttp.Route{valid}, DNSTimeout: -time.Second},
		{Routes: []pnhttp.Route{valid}, ConnectTimeout: -time.Second},
	} {
		if _, err := pnhttp.NewTransport(cfg); err == nil {
			t.Errorf("accepted config %+v", cfg)
		}
	}
}
