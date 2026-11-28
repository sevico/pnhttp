package pnhttp

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestHealthFailureWindowAndClassification(t *testing.T) {
	start := time.Now()
	policy := HealthConfig{FailureThreshold: 3, FailureWindow: time.Second, Cooldown: time.Minute}
	var s circuit
	for _, delta := range []time.Duration{0, 900 * time.Millisecond, 1100 * time.Millisecond} {
		s.fail(start.Add(delta), policy)
	}
	if !s.retryAt.IsZero() {
		t.Fatal("counted expired failure")
	}
	s.fail(start.Add(1200*time.Millisecond), policy)
	if s.available(start.Add(time.Second)) || !s.available(start.Add(2*time.Minute)) {
		t.Fatal("wrong cooldown")
	}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&dialError{"DNS lookup", &net.DNSError{IsTimeout: true}}, true},
		{&dialError{"DNS lookup", &net.DNSError{IsNotFound: true}}, false},
		{&dialError{"TCP dial", errors.New("refused")}, true},
		{errors.New("TLS failure"), false},
	} {
		if pathFailure(tc.err) != tc.want {
			t.Fatal(tc.err)
		}
	}
}

func TestProbeThresholdIndependentOfPassiveWindow(t *testing.T) {
	now := time.Now()
	tr, err := NewTransport(Config{
		Routes: []Route{{Name: "A", SourceIP: "127.0.0.2"}},
		Health: &HealthConfig{FailureThreshold: 3, FailureWindow: time.Nanosecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	r := tr.routes[0]
	const target = "example.test:80"
	failure := &dialError{"TCP dial", errors.New("connection refused")}
	for i := 0; i < 3; i++ {
		tr.observe(r, target, now, failure, recoveryTrial{}, true)
	}
	if tr.health.targets[target].route(r).available(time.Now()) {
		t.Fatal("periodic failures never ejected the route")
	}
	// An older business success arriving late cannot cancel the cooldown.
	tr.observe(r, target, now, nil, recoveryTrial{}, false)
	if tr.health.targets[target].route(r).available(time.Now()) {
		t.Fatal("stale success cleared newer ejection")
	}
}

func TestWeightsOfRemainingRoutesAndBoundedState(t *testing.T) {
	tr, err := NewTransport(Config{
		Routes: []Route{{Name: "A", SourceIP: "127.0.0.2", Weight: 3}, {Name: "B", SourceIP: "127.0.0.3", Weight: 2}, {Name: "C", SourceIP: "127.0.0.4", Weight: 1}},
		Health: &HealthConfig{MaxTargets: 1, FailureThreshold: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	const failed = "failed.example:443"
	tr.observe(tr.routes[0], failed, time.Now(), &dialError{"TCP dial", errors.New("refused")}, recoveryTrial{}, false)
	for _, tc := range []struct {
		target string
		want   [3]int
	}{
		{failed, [3]int{0, 40, 20}}, {"healthy.example:443", [3]int{30, 20, 10}},
	} {
		var counts [3]int
		for i := 0; i < 60; i++ {
			r, _, err := tr.candidates(context.Background(), tc.target)
			if err != nil {
				t.Fatal(err)
			}
			for j, route := range tr.routes {
				if r[0] == route {
					counts[j]++
				}
			}
		}
		if counts != tc.want {
			t.Fatalf("%s got %v want %v", tc.target, counts, tc.want)
		}
	}
	if tr.health.track("other.example:443", time.Now()) != nil || len(tr.health.targets) != 1 {
		t.Fatal("evicted a cooling destination")
	}
}
