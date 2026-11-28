// Package pnhttp routes HTTP requests through independently pooled source IPs.
package pnhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Route identifies a local source address. A zero Weight defaults to one.
type Route struct {
	Name      string
	SourceIP  string
	Weight    int
	DNSServer string // Optional literal IP:port for DNS queries from SourceIP.
}

// Config configures a direct HTTP/HTTPS transport. The zero timeout values
// select five seconds for DNS and five seconds for TCP connection establishment.
// Use http.Client.Timeout or the request context for the whole request.
type Config struct {
	Routes            []Route
	TryNextRoute      bool // Weighted requests may try other configured routes.
	FallbackToSystem  bool // Allow an additional attempt using the OS default route.
	DNSTimeout        time.Duration
	ConnectTimeout    time.Duration
	TLSClientConfig   *tls.Config
	DisableKeepAlives bool
	Health            *HealthConfig   // Passive detection on configured routes.
	ActiveProbe       *ProbeConfig    // Enables health tracking and periodic DNS/TCP checks.
	DNSCache          *DNSCacheConfig // Per-route DNS caching and optional longer address reuse.

	// OnAttempt runs after each route attempt, before the next attempt or
	// response body read. It may run concurrently for different requests.
	OnAttempt func(context.Context, Attempt)
}

// Attempt describes one route attempt. An empty Route denotes the system route.
// LocalAddr and RemoteAddr contain the actual socket endpoints when available.
type Attempt struct {
	Route      string
	Fallback   bool
	LocalAddr  string
	RemoteAddr string
	Reused     bool
	Err        error
}

type routeKey struct{}
type requestContextKey struct{}

type dialRequest struct {
	ctx        context.Context
	connection atomic.Pointer[httptrace.GotConnInfo]
}

// WithRoute pins a request to a configured route name. TryNextRoute only applies
// to unpinned requests. FallbackToSystem still applies when explicitly enabled.
func WithRoute(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, routeKey{}, name)
}

type outlet struct {
	name         string
	pool         *http.Transport
	dialer       *routeDialer
	weight       int64
	sourceHealth circuit // A confirmed local bind failure affects all destinations.
}

// Transport is a concurrent http.RoundTripper. Construct it with NewTransport.
type Transport struct {
	routes     []*outlet
	byName     map[string]*outlet
	system     *outlet
	tryNext    bool
	onAttempt  func(context.Context, Attempt)
	mu         sync.Mutex
	weights    weightedPicker
	health     *healthTable
	passive    bool
	closed     atomic.Bool
	closeOnce  sync.Once
	stopProbes context.CancelFunc
	workers    sync.WaitGroup
}

// NewTransport creates a separate connection pool for every configured route.
// The system route has its own pool and is enabled only by FallbackToSystem.
func NewTransport(cfg Config) (*Transport, error) {
	if len(cfg.Routes) == 0 {
		return nil, errors.New("pnhttp: configure at least one source route")
	}
	if cfg.DNSTimeout < 0 || cfg.ConnectTimeout < 0 {
		return nil, errors.New("pnhttp: timeouts must be nonnegative")
	}
	if cfg.DNSTimeout == 0 {
		cfg.DNSTimeout = 5 * time.Second
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	t := &Transport{
		byName:    make(map[string]*outlet, len(cfg.Routes)),
		tryNext:   cfg.TryNextRoute,
		onAttempt: cfg.OnAttempt,
		passive:   cfg.Health != nil,
	}
	if cfg.Health != nil || cfg.ActiveProbe != nil {
		var err error
		t.health, err = newHealthTable(cfg.Health)
		if err != nil {
			return nil, err
		}
	}
	var totalWeight int64
	for _, route := range cfg.Routes {
		if strings.TrimSpace(route.Name) == "" {
			return nil, errors.New("pnhttp: route name is empty")
		}
		if t.byName[route.Name] != nil {
			return nil, fmt.Errorf("pnhttp: duplicate route %q", route.Name)
		}
		if route.Weight < 0 {
			return nil, fmt.Errorf("pnhttp: negative weight for route %q", route.Name)
		}
		weight := int64(max(1, route.Weight))
		// Smooth weighted round robin keeps a signed running score per route.
		// Their sum is zero and each is bounded below by -totalWeight.
		if weight > math.MaxInt64/int64(len(cfg.Routes))-totalWeight {
			return nil, errors.New("pnhttp: total route weight is too large")
		}
		d, err := newRouteDialer(route, cfg)
		if err != nil {
			return nil, fmt.Errorf("pnhttp: route %q: %w", route.Name, err)
		}
		r := &outlet{name: route.Name, weight: weight, pool: newPool(d, cfg), dialer: d}
		t.routes = append(t.routes, r)
		t.byName[route.Name] = r
		totalWeight += weight
	}
	if cfg.FallbackToSystem {
		t.system = &outlet{pool: newPool(systemDialer(cfg), cfg)}
	}
	if cfg.ActiveProbe != nil {
		probes, err := configureProbes(*cfg.ActiveProbe)
		if err != nil {
			return nil, err
		}
		t.startProbes(probes)
	}
	return t, nil
}

func newPool(d *routeDialer, cfg Config) *http.Transport {
	return &http.Transport{
		DialContext:           d.dialContext,
		TLSClientConfig:       cfg.TLSClientConfig.Clone(),
		ForceAttemptHTTP2:     true,
		DisableKeepAlives:     cfg.DisableKeepAlives,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

func (t *Transport) candidates(ctx context.Context, target string) ([]*outlet, recoveryTrial, error) {
	var trial recoveryTrial
	if err := ctx.Err(); err != nil {
		return nil, trial, err
	}
	if t.closed.Load() {
		return nil, trial, net.ErrClosed
	}
	var routes []*outlet
	if name, pinned := ctx.Value(routeKey{}).(string); pinned {
		r := t.byName[name]
		if r == nil {
			return nil, trial, fmt.Errorf("pnhttp: unknown route %q", name)
		}
		routes = append(routes, r)
	} else {
		if len(t.routes) == 0 {
			return nil, trial, errors.New("pnhttp: no configured routes")
		}
		var primary *outlet
		primary, trial = t.pickPrimary(target)
		if primary != nil {
			routes = append(routes, primary)
			if t.tryNext {
				// Health filters only the primary. Explicit fallback preserves
				// the configuration order, even for a route in cooldown.
				i := slices.Index(t.routes, primary)
				routes = append(routes, t.routes[i+1:]...)
				routes = append(routes, t.routes[:i]...)
			}
		}
	}
	if t.system != nil {
		routes = append(routes, t.system)
	}
	if len(routes) == 0 {
		return nil, trial, fmt.Errorf("%w for %s", ErrNoHealthyRoute, target)
	}
	return routes, trial, nil
}

// RoundTrip executes a single HTTP transaction. Only pre-send DNS and TCP
// errors permit switching routes. A request with a body needs GetBody for
// another attempt because the underlying transport closes it even on error.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("pnhttp: nil request")
	}
	ctx := req.Context()
	var target string
	if t.health != nil {
		target = requestTarget(req.URL)
	}
	routes, firstTrial, err := t.candidates(ctx, target)
	if err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}

	var failures []error
	body := req.Body
	for i, r := range routes {
		trial := firstTrial
		if i > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			trial = recoveryTrial{}
			body, err = reopenBody(req)
			if err != nil {
				return nil, errors.Join(append(failures, err)...)
			}
		}
		resp, attemptErr, mayFallback := t.attempt(r, req, body, i > 0 || r == t.system, target, trial)
		if attemptErr == nil {
			return resp, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r == t.system {
			failures = append(failures, fmt.Errorf("pnhttp: system route: %w", attemptErr))
		} else {
			failures = append(failures, fmt.Errorf("pnhttp: route %q: %w", r.name, attemptErr))
		}
		if !mayFallback {
			break
		}
	}
	return nil, errors.Join(failures...)
}

func reopenBody(req *http.Request) (io.ReadCloser, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return req.Body, nil
	}
	if req.GetBody == nil {
		return nil, errors.New("pnhttp: fallback requires GetBody")
	}
	body, err := req.GetBody()
	if err != nil {
		if body != nil {
			body.Close()
		}
		return nil, fmt.Errorf("pnhttp: reopen request body: %w", err)
	}
	if body == nil {
		return nil, errors.New("pnhttp: GetBody returned a nil body")
	}
	return body, nil
}

func (t *Transport) attempt(r *outlet, req *http.Request, body io.ReadCloser, fallback bool, target string, trial recoveryTrial) (*http.Response, error, bool) {
	if trial.needed() {
		err := t.checkPath(req.Context(), req.Context(), r, target, trial, false)
		if err != nil {
			if body != nil {
				body.Close()
			}
			if t.onAttempt != nil {
				t.onAttempt(req.Context(), Attempt{Route: r.name, Fallback: fallback, Err: err})
			}
			var failed *dialError
			return nil, err, errors.As(err, &failed)
		}
	}
	started := time.Now()
	// A pooled connection may already have handled this request before net/http
	// attempts a fresh dial. A final dial error alone cannot establish that no
	// HTTP bytes were sent. GotConn covers both HTTP/1 and HTTP/2.
	request := &dialRequest{ctx: req.Context()}
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		request.connection.Store(&info)
	}}
	wireCtx := httptrace.WithClientTrace(req.Context(), trace)
	if r.dialer != nil && r.dialer.cache != nil {
		wireCtx = context.WithValue(wireCtx, requestContextKey{}, request)
	}
	wireReq := req.WithContext(wireCtx)
	wireReq.Body = body
	resp, err := r.pool.RoundTrip(wireReq)
	info := request.connection.Load()
	var dialErr *dialError
	mayFallback := info == nil && errors.As(err, &dialErr)
	if t.passive && r != t.system && target != "" && req.Context().Err() == nil {
		if mayFallback || (info != nil && !info.Reused && err == nil) {
			t.observe(r, target, started, err, recoveryTrial{}, false)
		}
	}
	if t.onAttempt != nil {
		event := Attempt{Route: r.name, Fallback: fallback, Err: err}
		if info != nil {
			event.LocalAddr = info.Conn.LocalAddr().String()
			event.RemoteAddr = info.Conn.RemoteAddr().String()
			event.Reused = info.Reused
		}
		t.onAttempt(req.Context(), event)
	}
	if resp != nil {
		resp.Request = req
	}
	return resp, err, mayFallback
}

// Close stops all active probes, releases idle connections and rejects future
// requests. In-flight HTTP responses can still be consumed. Close is idempotent.
func (t *Transport) Close() error {
	t.closeOnce.Do(func() {
		t.closed.Store(true)
		if t.stopProbes != nil {
			t.stopProbes()
			t.workers.Wait()
		}
		t.CloseIdleConnections()
	})
	return nil
}

// CloseIdleConnections releases idle connections in all route pools.
func (t *Transport) CloseIdleConnections() {
	for _, r := range t.routes {
		r.pool.CloseIdleConnections()
	}
	if t.system != nil {
		t.system.pool.CloseIdleConnections()
	}
}
