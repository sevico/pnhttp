package pnhttp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// ErrNoHealthyRoute means that all weighted routes to this destination are
// cooling down or already testing recovery, and system fallback is disabled.
var ErrNoHealthyRoute = errors.New("pnhttp: no healthy route")

// HealthConfig enables passive health tracking. Zero values select three
// consecutive failures in 30 seconds, a 30-second cooldown and 1024 destinations.
type HealthConfig struct {
	FailureThreshold int
	FailureWindow    time.Duration
	Cooldown         time.Duration
	MaxTargets       int
}

// ProbeConfig enables periodic fresh DNS and TCP checks on each source route.
// Targets are host:port pairs. The default interval is 30s and timeout is 5s.
type ProbeConfig struct {
	Targets  []string
	Interval time.Duration
	Timeout  time.Duration
}

type circuit struct {
	failures      []time.Time
	probeFailures int
	retryAt       time.Time
	changed       time.Time
	testing       bool
}

func (s *circuit) available(now time.Time) bool {
	return s == nil || (!s.testing && !now.Before(s.retryAt))
}

func (s *circuit) eject(now time.Time, cooldown time.Duration) {
	*s = circuit{retryAt: now.Add(cooldown), changed: now}
}

func (s *circuit) fail(now time.Time, policy HealthConfig) {
	cutoff := now.Add(-policy.FailureWindow)
	for len(s.failures) > 0 && s.failures[0].Before(cutoff) {
		s.failures = s.failures[1:]
	}
	s.failures = append(s.failures, now)
	if len(s.failures) >= policy.FailureThreshold {
		s.eject(now, policy.Cooldown)
	}
}

type destinationHealth struct {
	routes  map[*outlet]*circuit
	weights weightedPicker
	used    time.Time
}

func (d *destinationHealth) route(r *outlet) *circuit {
	if d == nil {
		return nil
	}
	return d.routes[r]
}

type healthTable struct {
	policy        HealthConfig
	targets       map[string]*destinationHealth // Guarded by Transport.mu, as are the circuits.
	sourceWeights weightedPicker
}

func newHealthTable(config *HealthConfig) (*healthTable, error) {
	var policy HealthConfig
	if config != nil {
		policy = *config
	}
	if policy.FailureThreshold < 0 || policy.FailureWindow < 0 || policy.Cooldown < 0 || policy.MaxTargets < 0 {
		return nil, errors.New("pnhttp: health limits must be nonnegative")
	}
	if policy.FailureThreshold == 0 {
		policy.FailureThreshold = 3
	}
	if policy.FailureWindow == 0 {
		policy.FailureWindow = 30 * time.Second
	}
	if policy.Cooldown == 0 {
		policy.Cooldown = 30 * time.Second
	}
	if policy.MaxTargets == 0 {
		policy.MaxTargets = 1024
	}
	return &healthTable{policy: policy, targets: make(map[string]*destinationHealth)}, nil
}

// Prefer evicting healthy destinations. Never evict an in-flight trial.
func (h *healthTable) track(target string, now time.Time) *destinationHealth {
	if d := h.targets[target]; d != nil {
		d.used = now
		return d
	}
	if len(h.targets) >= h.policy.MaxTargets {
		var oldest string
		var oldestTime time.Time
		for key, d := range h.targets {
			busy := false
			for _, s := range d.routes {
				if !s.retryAt.IsZero() {
					busy = true
					break
				}
			}
			if !busy && (oldest == "" || d.used.Before(oldestTime)) {
				oldest, oldestTime = key, d.used
			}
		}
		if oldest == "" {
			return nil
		}
		delete(h.targets, oldest)
	}
	d := &destinationHealth{routes: make(map[*outlet]*circuit), used: now}
	h.targets[target] = d
	return d
}

// A picker keeps smooth weighted round-robin scores for a particular set of
// available routes. Changing membership starts a new cycle without weight debt.
type weightedPicker struct {
	routes []*outlet
	scores []int64
}

func (p *weightedPicker) next(routes []*outlet) int {
	if len(routes) == 1 {
		return 0
	}
	if !slices.Equal(p.routes, routes) {
		p.routes = slices.Clone(routes)
		p.scores = make([]int64, len(routes))
	}
	var total int64
	first := 0
	for i, r := range routes {
		total += r.weight
		p.scores[i] += r.weight
		if p.scores[i] > p.scores[first] {
			first = i
		}
	}
	p.scores[first] -= total
	return first
}

// Select and reserve a possible recovery attempt under the same lock. Other
// destinations with no ejections continue using the normal weighted sequence.
func (t *Transport) pickPrimary(target string) (*outlet, recoveryTrial) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.health == nil || target == "" {
		return t.routes[t.weights.next(t.routes)], recoveryTrial{}
	}
	now := time.Now()
	d := t.health.targets[target]
	var targetFiltered bool
	eligible := make([]*outlet, 0, len(t.routes))
	for _, r := range t.routes {
		if !r.sourceHealth.available(now) {
			continue
		}
		if !d.route(r).available(now) {
			targetFiltered = true
			continue
		}
		eligible = append(eligible, r)
	}
	if len(eligible) == 0 {
		return nil, recoveryTrial{}
	}
	picker := &t.weights
	if targetFiltered {
		picker = &d.weights
	} else if len(eligible) != len(t.routes) {
		picker = &t.health.sourceWeights
	}
	primary := eligible[picker.next(eligible)]
	trial, _ := t.reserve(primary, target, now)
	return primary, trial
}

func endpoint(host, port string) (string, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || host == "" {
		return "", fmt.Errorf("pnhttp: invalid host or port %q", net.JoinHostPort(host, port))
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.String() // IPv6 zone names can be case-sensitive.
	} else {
		if strings.ContainsAny(host, " /\\?#@:%\t\r\n") {
			return "", fmt.Errorf("pnhttp: invalid host %q", host)
		}
		if strings.IndexFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) >= 0 {
			host, err = idna.Lookup.ToASCII(host)
			if err != nil {
				return "", fmt.Errorf("pnhttp: probe hostname: %w", err)
			}
		}
		host = strings.ToLower(host)
	}
	return net.JoinHostPort(host, strconv.FormatUint(n, 10)), nil
}

func requestTarget(u *url.URL) string {
	if u == nil {
		return ""
	}
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "http":
			port = "80"
		case "https":
			port = "443"
		default:
			return ""
		}
	}
	target, _ := endpoint(u.Hostname(), port)
	return target
}

type recoveryTrial struct{ source, target *circuit }

func (trial recoveryTrial) needed() bool { return trial.source != nil || trial.target != nil }

// Called under Transport.mu. Reserve only routes that will actually be tried.
func (t *Transport) reserve(r *outlet, target string, now time.Time) (recoveryTrial, bool) {
	var trial recoveryTrial
	if t.health == nil || target == "" || r == t.system {
		return trial, true
	}
	s := t.health.targets[target].route(r)
	if !r.sourceHealth.available(now) || !s.available(now) {
		return trial, false
	}
	if !r.sourceHealth.retryAt.IsZero() {
		r.sourceHealth.testing = true
		trial.source = &r.sourceHealth
	}
	if s != nil && !s.retryAt.IsZero() {
		s.testing = true
		trial.target = s
	}
	return trial, true
}

func (t *Transport) release(trial recoveryTrial) {
	if !trial.needed() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if trial.source != nil {
		trial.source.testing = false
	}
	if trial.target != nil {
		trial.target.testing = false
	}
}

func pathFailure(err error) bool {
	var d *dialError
	if !errors.As(err, &d) {
		return false
	}
	if d.stage == "TCP dial" {
		return true
	}
	var dns *net.DNSError
	return errors.As(err, &dns) && !dns.IsNotFound && (dns.Timeout() || dns.Temporary())
}

// Account once per complete route attempt. An older, late result must not undo
// a newer ejection or recovery. Only a fresh trial may reopen an ejected path.
func (t *Transport) observe(r *outlet, target string, started time.Time, err error, trial recoveryTrial, active bool) {
	bad := pathFailure(err)
	var bindErr error
	var dnsErr *net.DNSError
	if (bad && (errors.As(err, &dnsErr) || errors.Is(err, syscall.EADDRNOTAVAIL))) || (trial.source != nil && err != nil) {
		bindErr = r.dialer.sourceBindError()
	}
	missing := errors.Is(bindErr, syscall.EADDRNOTAVAIL)
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if trial.source != nil {
		trial.source.testing = false
		if bindErr != nil {
			trial.source.eject(now, t.health.policy.Cooldown)
		} else {
			*trial.source = circuit{changed: now}
		}
	} else if missing && r.sourceHealth.retryAt.IsZero() && !started.Before(r.sourceHealth.changed) {
		r.sourceHealth.eject(now, t.health.policy.Cooldown)
	}
	if trial.target != nil {
		if err == nil {
			*trial.target = circuit{changed: now}
		} else {
			trial.target.eject(now, t.health.policy.Cooldown)
		}
		return
	}
	if missing || (err != nil && !bad) {
		return
	}
	d := t.health.targets[target]
	if bad {
		d = t.health.track(target, now)
	}
	if d == nil {
		return
	}
	s := d.route(r)
	if s == nil {
		if !bad {
			return
		}
		s = &circuit{}
		d.routes[r] = s
	}
	if !s.retryAt.IsZero() || started.Before(s.changed) {
		return
	}
	d.used = now
	switch {
	case !bad:
		*s = circuit{changed: now}
	case active:
		// A configured probe interval may be longer than the passive window.
		s.probeFailures++
		if s.probeFailures >= t.health.policy.FailureThreshold {
			s.eject(now, t.health.policy.Cooldown)
		}
	default:
		s.fail(now, t.health.policy)
	}
}

func (t *Transport) checkPath(parent, ctx context.Context, r *outlet, target string, trial recoveryTrial, active bool) error {
	started := time.Now()
	err := r.dialer.probe(ctx, target)
	if parent.Err() != nil {
		t.release(trial)
		return parent.Err()
	}
	t.observe(r, target, started, err, trial, active)
	return err
}

func configureProbes(input ProbeConfig) (ProbeConfig, error) {
	if len(input.Targets) == 0 || input.Interval < 0 || input.Timeout < 0 {
		return ProbeConfig{}, errors.New("pnhttp: probes need host:port targets and nonnegative timeouts")
	}
	cfg := ProbeConfig{Interval: input.Interval, Timeout: input.Timeout}
	if cfg.Interval == 0 {
		cfg.Interval = 30 * time.Second
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	for _, raw := range input.Targets {
		host, port, err := net.SplitHostPort(raw)
		if err != nil {
			return ProbeConfig{}, fmt.Errorf("pnhttp: probe target %q: %w", raw, err)
		}
		target, err := endpoint(host, port)
		if err != nil {
			return ProbeConfig{}, err
		}
		if !slices.Contains(cfg.Targets, target) {
			cfg.Targets = append(cfg.Targets, target)
		}
	}
	return cfg, nil
}

func (t *Transport) startProbes(cfg ProbeConfig) {
	ctx, cancel := context.WithCancel(context.Background())
	t.stopProbes = cancel
	for _, r := range t.routes {
		t.workers.Add(1)
		go func(r *outlet) {
			defer t.workers.Done()
			ticker := time.NewTicker(cfg.Interval)
			defer ticker.Stop()
			for {
				for _, target := range cfg.Targets {
					if ctx.Err() != nil {
						return
					}
					t.mu.Lock()
					trial, ok := t.reserve(r, target, time.Now())
					t.mu.Unlock()
					if ok {
						probeCtx, stop := context.WithTimeout(ctx, cfg.Timeout)
						t.checkPath(ctx, probeCtx, r, target, trial, true)
						stop()
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}(r)
	}
}
