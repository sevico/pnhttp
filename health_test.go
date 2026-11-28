package pnhttp_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sevico/pnhttp"
)

func TestPassiveEjectionOnlyAffectsOnePath(t *testing.T) {
	api := newEchoServer(t)
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		if src.String() == "127.0.0.2" {
			return netip.MustParseAddr("127.0.0.42"), true
		}
		return netip.MustParseAddr("127.0.0.1"), true
	})
	var attempts []string
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "B", SourceIP: "127.0.0.3", DNSServer: ns}},
		Health: &pnhttp.HealthConfig{FailureThreshold: 2}, TryNextRoute: true,
		OnAttempt: func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a.Route) },
	})
	ctx := context.Background()
	pin := pnhttp.WithRoute(ctx, "A")
	dest := withHost(t, api.URL, "path.pnhttp.test.").String()
	check := func(c context.Context, target string, wantOK bool, want ...string) {
		t.Helper()
		attempts = nil
		_, err := get(c, client, target)
		if (err == nil) != wantOK || !reflect.DeepEqual(attempts, want) {
			t.Fatalf("attempts=%v err=%v, want %v success=%v", attempts, err, want, wantOK)
		}
	}
	check(ctx, dest, true, "A", "B")
	check(pin, dest, false, "A")
	for i := 0; i < 4; i++ {
		check(ctx, dest, true, "B")
	}
	check(pin, dest, false, "A")
	check(ctx, api.URL, true, "B")
	check(ctx, api.URL, true, "A")
}

func TestSingleFreshRecoveryWithWarmDNSCache(t *testing.T) {
	api := newEchoServer(t)
	var healthy atomic.Bool
	var queries atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		queries.Add(1)
		if healthy.Load() {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return netip.MustParseAddr("127.0.0.1"), true
		}
		return netip.MustParseAddr("127.0.0.42"), true
	})
	defer unblock()
	const cooldown = 50 * time.Millisecond
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}},
		Health: &pnhttp.HealthConfig{FailureThreshold: 1, Cooldown: cooldown}, DNSCache: &pnhttp.DNSCacheConfig{},
	})
	target := withHost(t, api.URL, "recover.pnhttp.test.").String()
	ctx := context.Background()
	if _, err := get(ctx, client, target); err == nil || errors.Is(err, pnhttp.ErrNoHealthyRoute) {
		t.Fatalf("first failure: %v", err)
	}
	if _, err := get(ctx, client, target); !errors.Is(err, pnhttp.ErrNoHealthyRoute) {
		t.Fatalf("not cooling down: %v", err)
	}
	healthy.Store(true)
	time.Sleep(cooldown)
	result := make(chan error, 1)
	go func() { _, err := get(ctx, client, target); result <- err }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery did not bypass the old DNS answer")
	}
	for i := 0; i < 12; i++ {
		if _, err := get(ctx, client, target); !errors.Is(err, pnhttp.ErrNoHealthyRoute) {
			t.Fatalf("overlapping recovery: %v", err)
		}
	}
	unblock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	client.CloseIdleConnections()
	if _, err := get(ctx, client, target); err != nil {
		t.Fatal(err)
	}
	if n := queries.Load(); n != 2 {
		t.Fatalf("got %d DNS queries; expected initial and one fresh recovery", n)
	}
}

func TestExplicitFallbackTriesCoolingRouteInConfigOrder(t *testing.T) {
	api := newEchoServer(t)
	var aReady atomic.Bool
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		if src.String() == "127.0.0.2" && aReady.Load() {
			return netip.MustParseAddr("127.0.0.1"), true
		}
		return netip.MustParseAddr("127.0.0.42"), true
	})
	var attempts []pnhttp.Attempt
	client := newClient(t, pnhttp.Config{
		Routes: []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}, {Name: "B", SourceIP: "127.0.0.3", DNSServer: ns}},
		Health: &pnhttp.HealthConfig{FailureThreshold: 1, Cooldown: time.Minute}, TryNextRoute: true,
		OnAttempt: func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
	})
	ctx := context.Background()
	target := withHost(t, api.URL, "last-choice.pnhttp.test.").String()
	if _, err := get(pnhttp.WithRoute(ctx, "A"), client, target); err == nil {
		t.Fatal("expected pinned A to fail")
	}
	aReady.Store(true)
	attempts = nil
	if _, err := get(ctx, client, target); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 2 || attempts[0].Route != "B" || attempts[0].Fallback || attempts[1].Route != "A" || !attempts[1].Fallback {
		t.Fatalf("unexpected fallback %+v", attempts)
	}
	attempts = nil
	if _, err := get(ctx, client, target); !errors.Is(err, pnhttp.ErrNoHealthyRoute) || len(attempts) != 0 {
		t.Fatalf("cooling primary selected: %+v, %v", attempts, err)
	}
}

func TestActiveProbeRecoversWithoutHTTP(t *testing.T) {
	var httpCalls atomic.Int32
	accepted := make(chan string, 16)
	api := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	api.Config.ConnState = func(c net.Conn, s http.ConnState) {
		if s == http.StateNew {
			select {
			case accepted <- c.RemoteAddr().String():
			default:
			}
		}
	}
	api.Start()
	defer api.Close()
	var healthy atomic.Bool
	var queries atomic.Int32
	ns := listenDNS(t, func(src netip.Addr) (netip.Addr, bool) {
		if src.String() != "127.0.0.2" {
			t.Errorf("unexpected probe DNS source %v", src)
		}
		queries.Add(1)
		if healthy.Load() {
			return netip.MustParseAddr("127.0.0.1"), true
		}
		return netip.MustParseAddr("127.0.0.42"), true
	})
	target := withHost(t, api.URL, "active.pnhttp.test.")
	tr, err := pnhttp.NewTransport(pnhttp.Config{
		Routes: []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}},
		Health: &pnhttp.HealthConfig{FailureThreshold: 1, Cooldown: 25 * time.Millisecond}, DNSCache: &pnhttp.DNSCacheConfig{},
		ActiveProbe: &pnhttp.ProbeConfig{Targets: []string{target.Host}, Interval: 15 * time.Millisecond, Timeout: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	client := &http.Client{Transport: tr, Timeout: time.Second}
	// Two queries without HTTP establish that the worker is also checking recovery.
	deadline := time.Now().Add(2 * time.Second)
	for queries.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if queries.Load() < 2 {
		t.Fatal("no periodic DNS checks")
	}
	healthy.Store(true)
	select {
	case peer := <-accepted:
		ip, _, err := net.SplitHostPort(peer)
		if err != nil || ip != "127.0.0.2" {
			t.Fatalf("probe peer %s", peer)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no successful fresh TCP probe")
	}
	if httpCalls.Load() != 0 {
		t.Fatal("an active probe sent HTTP")
	}
	// TCP accept can precede the worker recording its success by a few instructions.
	for {
		resp, err := client.Get(target.String())
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != 503 {
				t.Fatal(resp.Status)
			}
			break
		}
		if !errors.Is(err, pnhttp.ErrNoHealthyRoute) || time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := get(context.Background(), client, target.String()); err != nil {
		t.Fatalf("HTTP 503 ejected a reachable route: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	before := queries.Load()
	time.Sleep(50 * time.Millisecond)
	if queries.Load() != before {
		t.Fatal("probe continued after Close")
	}
	if _, err := client.Get(target.String()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed transport: %v", err)
	}
}

func TestConfirmedUnbindableSourceAndSystemFallback(t *testing.T) {
	const source = "192.0.2.221"
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(source)})
	if err == nil {
		c.Close()
		t.Skip("documentation address is bindable on this machine")
	}
	api := newEchoServer(t)
	other := newEchoServer(t)
	for _, system := range []bool{false, true} {
		t.Run(fmt.Sprint("system=", system), func(t *testing.T) {
			var attempts []pnhttp.Attempt
			client := newClient(t, pnhttp.Config{
				Routes: []pnhttp.Route{{Name: "unavailable", SourceIP: source}}, Health: &pnhttp.HealthConfig{},
				FallbackToSystem: system, OnAttempt: func(_ context.Context, a pnhttp.Attempt) { attempts = append(attempts, a) },
			})
			ctx := context.Background()
			_, err := get(ctx, client, api.URL)
			if (err == nil) != system || len(attempts) == 0 || attempts[0].Route != "unavailable" {
				t.Fatalf("first attempt %v, %v", attempts, err)
			}
			attempts = nil
			_, err = get(ctx, client, other.URL)
			if system {
				if err != nil || len(attempts) != 1 || attempts[0].Route != "" || !attempts[0].Fallback {
					t.Fatalf("all cooling down: %v, %v", attempts, err)
				}
			} else if !errors.Is(err, pnhttp.ErrNoHealthyRoute) || len(attempts) != 0 {
				t.Fatalf("whole source: %v, %v", attempts, err)
			}
		})
	}
}

func TestHealthCacheAndProbeConfigValidation(t *testing.T) {
	route := []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.1"}}
	for _, cfg := range []pnhttp.Config{
		{Health: &pnhttp.HealthConfig{FailureThreshold: -1}}, {Health: &pnhttp.HealthConfig{Cooldown: -1}},
		{DNSCache: &pnhttp.DNSCacheConfig{MaxTTL: -1}}, {DNSCache: &pnhttp.DNSCacheConfig{MaxEntries: -1}},
		{DNSCache: &pnhttp.DNSCacheConfig{MaxAddressAge: -1}},
		{ActiveProbe: &pnhttp.ProbeConfig{}}, {ActiveProbe: &pnhttp.ProbeConfig{Targets: []string{"host:0"}}},
		{ActiveProbe: &pnhttp.ProbeConfig{Targets: []string{"https://host/path"}}},
	} {
		cfg.Routes = route
		if tr, err := pnhttp.NewTransport(cfg); err == nil {
			tr.Close()
			t.Fatalf("accepted invalid configuration %+v", cfg)
		}
	}
}

func TestActiveProbeCloseCancelsBlockedDNS(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	ns := listenDNS(t, func(netip.Addr) (netip.Addr, bool) { once.Do(func() { close(started) }); return netip.Addr{}, false })
	tr, err := pnhttp.NewTransport(pnhttp.Config{
		Routes:      []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}},
		ActiveProbe: &pnhttp.ProbeConfig{Targets: []string{"blocked.pnhttp.test.:80"}, Timeout: time.Minute},
		DNSCache:    &pnhttp.DNSCacheConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("probe did not start")
	}
	begin := time.Now()
	tr.Close()
	if time.Since(begin) > time.Second {
		t.Fatal("Close waited for the probe timeout")
	}
}

func TestHealthIgnoresNXDOMAINAndCallerDeadline(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprint("deadline=", timeout), func(t *testing.T) {
			var queries atomic.Int32
			ns := listenDNS(t, func(netip.Addr) (netip.Addr, bool) { queries.Add(1); return netip.Addr{}, !timeout })
			client := newClient(t, pnhttp.Config{Routes: []pnhttp.Route{{Name: "A", SourceIP: "127.0.0.2", DNSServer: ns}}, Health: &pnhttp.HealthConfig{FailureThreshold: 1}})
			target := url.URL{Scheme: "http", Host: "missing.pnhttp.test."}
			for i := 0; i < 2; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				_, err := get(ctx, client, target.String())
				cancel()
				if err == nil || errors.Is(err, pnhttp.ErrNoHealthyRoute) {
					t.Fatalf("ejected for unrelated error %v", err)
				}
			}
			if queries.Load() == 0 {
				t.Fatal("no DNS queries received")
			}
		})
	}
}
