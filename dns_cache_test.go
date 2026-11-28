package pnhttp

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

func wireQuery(t *testing.T, host string, typ dnsmessage.Type) ([]byte, dnsmessage.Question) {
	t.Helper()
	q := dnsmessage.Question{Name: dnsmessage.MustNewName(host), Type: typ, Class: dnsmessage.ClassINET}
	m := dnsmessage.Message{Header: dnsmessage.Header{ID: 42, RecursionDesired: true}, Questions: []dnsmessage.Question{q}}
	packet, err := m.Pack()
	if err != nil {
		t.Fatal(err)
	}
	return packet, q
}

func wireAnswer(t *testing.T, query []byte, ttl uint32) dnsmessage.Message {
	t.Helper()
	var m dnsmessage.Message
	if err := m.Unpack(query); err != nil {
		t.Fatal(err)
	}
	q := m.Questions[0]
	m.Response = true
	m.RecursionAvailable = true
	m.Additionals = nil
	h := dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: ttl}
	if q.Type == dnsmessage.TypeAAAA {
		m.Answers = []dnsmessage.Resource{{Header: h, Body: &dnsmessage.AAAAResource{AAAA: netip.MustParseAddr("::1").As16()}}}
	} else {
		m.Answers = []dnsmessage.Resource{
			{Header: h, Body: &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}},
			{Header: h, Body: &dnsmessage.AResource{A: [4]byte{127, 0, 0, 2}}},
		}
	}
	return m
}

func packed(t *testing.T, m dnsmessage.Message) []byte {
	t.Helper()
	p, err := m.Pack()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPositiveTTLAndCacheBounds(t *testing.T) {
	query, q := wireQuery(t, "alias.example.", dnsmessage.TypeA)
	for _, tc := range []struct {
		name   string
		change func(*dnsmessage.Message)
		ttl    time.Duration
	}{
		{"bounded by config", func(*dnsmessage.Message) {}, 5 * time.Second},
		{"short address TTL", func(m *dnsmessage.Message) { m.Answers[1].Header.TTL = 2 }, 2 * time.Second},
		{"short CNAME chain", func(m *dnsmessage.Message) {
			name := dnsmessage.MustNewName("origin.example.")
			for i := range m.Answers {
				m.Answers[i].Header.Name = name
			}
			m.Answers = append(m.Answers, dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1}, Body: &dnsmessage.CNAMEResource{CNAME: name}})
		}, time.Second},
		{"zero TTL", func(m *dnsmessage.Message) { m.Answers[1].Header.TTL = 0 }, 0},
		{"high bit TTL", func(m *dnsmessage.Message) { m.Answers[0].Header.TTL = 1 << 31 }, 0},
		{"truncated", func(m *dnsmessage.Message) { m.Truncated = true }, 0},
		{"NXDOMAIN", func(m *dnsmessage.Message) { m.RCode = dnsmessage.RCodeNameError }, 0},
		{"SERVFAIL", func(m *dnsmessage.Message) { m.RCode = dnsmessage.RCodeServerFailure }, 0},
		{"no answer", func(m *dnsmessage.Message) { m.Answers = nil }, 0},
		{"wrong ID", func(m *dnsmessage.Message) { m.ID++ }, 0},
		{"other question", func(m *dnsmessage.Message) { m.Questions[0].Name = dnsmessage.MustNewName("other.example.") }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := newDNSCache(DNSCacheConfig{MaxTTL: 5 * time.Second, MaxEntries: 1})
			if err != nil {
				t.Fatal(err)
			}
			key := questionKey("server", query)
			_, v := cache.begin(key, false, nil)
			x := dnsExchange{cache: cache, key: key, id: 42, question: q, version: v}
			m := wireAnswer(t, query, 30)
			tc.change(&m)
			p := packed(t, m)
			start := time.Now()
			x.remember(p)
			x.Close()
			if len(cache.pending) != 0 {
				t.Fatal("lookup retained after close")
			}
			e := cache.entries[key]
			if tc.ttl == 0 {
				if e != nil {
					t.Fatal("cached an invalid answer")
				}
				return
			}
			if e == nil {
				t.Fatal("positive answer was not cached")
			}
			item := e.Value.(*dnsEntry)
			if item.expires.Before(start.Add(tc.ttl)) || item.expires.After(time.Now().Add(tc.ttl)) || !bytes.Equal(p, item.answer) {
				t.Fatalf("wrong expiry or changed address list: %+v", item)
			}
		})
	}
	cache, _ := newDNSCache(DNSCacheConfig{MaxEntries: 1})
	a, b := dnsKey{"server", "A"}, dnsKey{"server", "B"}
	_, old := cache.begin(a, false, nil)
	_, fresh := cache.begin(a, true, nil)
	cache.put(a, fresh, []byte("fresh"), time.Second)
	cache.end(a)
	cache.put(a, old, []byte("old"), time.Second)
	cache.end(a)
	if buf, _ := cache.begin(a, false, nil); string(buf) != "fresh" {
		t.Fatal("late reply overwrote a fresh lookup")
	}
	_, v := cache.begin(b, false, nil)
	cache.put(b, v, []byte("B"), time.Second)
	cache.end(b)
	if len(cache.entries) != 1 || cache.entries[a] != nil {
		t.Fatal("cache capacity exceeded")
	}
	// Expiry is independent of LRU access and does not need a background timer.
	entry := cache.entries[b].Value.(*dnsEntry)
	entry.expires = time.Now().Add(-time.Second)
	if buf, _ := cache.begin(b, false, nil); buf != nil {
		t.Fatal("expired address returned")
	}
	cache.end(b)
}

func TestFreshDNSErrorDoesNotExtendOrReplaceValidAnswer(t *testing.T) {
	query, q := wireQuery(t, "refresh.example.", dnsmessage.TypeA)
	cache, _ := newDNSCache(DNSCacheConfig{})
	key := questionKey("server", query)
	record := func(m dnsmessage.Message, fresh bool) {
		_, version := cache.begin(key, fresh, nil)
		x := dnsExchange{cache: cache, key: key, id: 42, question: q, version: version}
		x.remember(packed(t, m))
		x.Close()
	}
	record(wireAnswer(t, query, 10), false)
	old := *cache.entries[key].Value.(*dnsEntry)
	m := wireAnswer(t, query, 30)
	m.RCode = dnsmessage.RCodeServerFailure
	record(m, true)
	now := cache.entries[key].Value.(*dnsEntry)
	if !now.expires.Equal(old.expires) || !bytes.Equal(now.answer, old.answer) {
		t.Fatal("temporary outage replaced the unexpired answer")
	}
	m = wireAnswer(t, query, 0)
	record(m, true)
	if cache.entries[key] != nil {
		t.Fatal("fresh zero TTL left a stale positive entry")
	}
}

// The server listens on both protocols at one address. UDP sends TC, TCP
// returns the full answer. No changes to the host's DNS configuration are needed.
func TestCacheWithSystemSuppliedServerAndTCP(t *testing.T) {
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: tcp.Addr().(*net.TCPAddr).Port})
	if err != nil {
		tcp.Close()
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	t.Cleanup(func() { tcp.Close(); udp.Close(); wg.Wait() })
	var packets, streams atomic.Int32
	wg.Add(2)
	go func() {
		defer wg.Done()
		buf := make([]byte, 4096)
		for {
			n, peer, err := udp.ReadFromUDP(buf)
			if err != nil {
				return
			}
			packets.Add(1)
			if peer.IP.String() != "127.0.0.2" {
				t.Errorf("UDP source %v", peer)
			}
			m := wireAnswer(t, buf[:n], 30)
			m.Truncated = true
			m.Answers = nil
			udp.WriteToUDP(packed(t, m), peer)
		}
	}()
	go func() {
		defer wg.Done()
		for {
			c, err := tcp.Accept()
			if err != nil {
				return
			}
			streams.Add(1)
			if c.RemoteAddr().(*net.TCPAddr).IP.String() != "127.0.0.2" {
				t.Errorf("TCP source %v", c.RemoteAddr())
			}
			var size [2]byte
			if _, err := io.ReadFull(c, size[:]); err != nil {
				c.Close()
				return
			}
			q := make([]byte, binary.BigEndian.Uint16(size[:]))
			if _, err := io.ReadFull(c, q); err != nil {
				c.Close()
				return
			}
			p := packed(t, wireAnswer(t, q, 30))
			frame := append(binary.BigEndian.AppendUint16(nil, uint16(len(p))), p...)
			c.Write(frame[:1])
			c.Write(frame[1:])
			c.Close()
		}
	}()
	d, err := newRouteDialer(Route{Name: "a", SourceIP: "127.0.0.2"}, Config{DNSCache: &DNSCacheConfig{}, DNSTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	routeDial := d.resolver.Dial
	// Inject exactly the address net.Resolver would supply from resolv.conf.
	d.resolver.Dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return routeDial(ctx, network, tcp.Addr().String())
	}
	want := []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("127.0.0.2")}
	var cached *dnsEntry
	for i, host := range []string{"system.pnhttp.test.", "SYSTEM.pnhttp.test."} {
		got, hit, err := d.lookup(context.Background(), host, d.resolver, nil)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, %v", got, err)
		}
		if (hit != nil) != (i == 1) {
			t.Fatalf("lookup %d, cache hit=%t", i, hit != nil)
		}
		cached = hit
	}
	if packets.Load() != 1 || streams.Load() != 1 {
		t.Fatalf("UDP=%d TCP=%d", packets.Load(), streams.Load())
	}
	got, _, err := d.lookup(context.Background(), "system.pnhttp.test.", d.resolver, cached)
	if err != nil || !slices.Equal(got, want) || packets.Load() != 2 || streams.Load() != 2 {
		t.Fatalf("refresh: got=%v err=%v UDP=%d TCP=%d", got, err, packets.Load(), streams.Load())
	}
}

func TestDNSCacheHonorsHostsAndIPv6(t *testing.T) {
	d, err := newRouteDialer(Route{Name: "a", SourceIP: "127.0.0.1", DNSServer: "127.0.0.1:1"}, Config{DNSCache: &DNSCacheConfig{}, DNSTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var dials atomic.Int32
	raw := d.resolver.Dial
	d.resolver.Dial = func(ctx context.Context, n, a string) (net.Conn, error) { dials.Add(1); return raw(ctx, n, a) }
	for i := 0; i < 2; i++ {
		got, hit, e := d.lookup(context.Background(), "localhost", d.resolver, nil)
		if e != nil || len(got) == 0 || hit != nil {
			t.Fatalf("hosts: %v %v, cache hit=%t", got, e, hit != nil)
		}
	}
	if dials.Load() != 0 {
		t.Fatal("hosts lookup reached DNS")
	}
	cache, _ := newDNSCache(DNSCacheConfig{})
	q6, question6 := wireQuery(t, "family.example.", dnsmessage.TypeAAAA)
	q4, _ := wireQuery(t, "family.example.", dnsmessage.TypeA)
	k6 := questionKey("server", q6)
	_, v := cache.begin(k6, false, nil)
	x := dnsExchange{cache: cache, key: k6, question: question6, id: 42, version: v}
	x.remember(packed(t, wireAnswer(t, q6, 6)))
	x.Close()
	if cache.entries[k6] == nil || cache.entries[questionKey("server", q4)] != nil {
		t.Fatal("address families mixed")
	}
}
