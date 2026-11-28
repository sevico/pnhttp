package pnhttp

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
)

type lookupContextKey struct{}

type lookupKey struct {
	host   string
	failed *dnsEntry
}

// Share the addresses and their cache provenance. net.Resolver's own lookup
// coalescing only returns the addresses to its waiters.
type addressLookup struct {
	failed  *dnsEntry
	hit     atomic.Pointer[dnsEntry]
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	ips     []netip.Addr
	err     error
}

func (d *routeDialer) lookup(ctx context.Context, host string, resolver *net.Resolver, failed *dnsEntry) ([]netip.Addr, *dnsEntry, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip.Unmap()}, nil, nil
	}
	cache := d.cache
	if cache == nil || resolver != d.resolver {
		ips, err := d.resolve(ctx, host, resolver)
		return ips, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	key := lookupKey{host: strings.ToLower(host), failed: failed}
	cache.mu.Lock()
	call := cache.lookups[key]
	if call == nil {
		// Each caller can leave independently. The last departing waiter
		// cancels the exchange, which also has its own DNS timeout.
		shared, cancel := context.WithCancel(context.WithoutCancel(ctx))
		call = &addressLookup{failed: failed, done: make(chan struct{}), cancel: cancel}
		cache.lookups[key] = call
		go d.runLookup(shared, host, key, call)
	}
	call.waiters++
	cache.mu.Unlock()

	select {
	case <-call.done:
		return call.ips, call.hit.Load(), call.err
	case <-ctx.Done():
		cache.mu.Lock()
		call.waiters--
		if call.waiters == 0 && cache.lookups[key] == call {
			delete(cache.lookups, key)
			call.cancel()
		}
		cache.mu.Unlock()
		return nil, nil, ctx.Err()
	}
}

func (d *routeDialer) runLookup(ctx context.Context, host string, key lookupKey, call *addressLookup) {
	ctx = context.WithValue(ctx, lookupContextKey{}, call)
	// Keep ordinary lookups, probes, and different failed generations from
	// joining one another inside net.Resolver and losing their cache policy.
	resolver := &net.Resolver{PreferGo: true, Dial: d.resolver.Dial}
	call.ips, call.err = d.resolve(ctx, host, resolver)
	call.cancel()
	d.cache.mu.Lock()
	if d.cache.lookups[key] == call {
		delete(d.cache.lookups, key)
	}
	close(call.done)
	d.cache.mu.Unlock()
}
