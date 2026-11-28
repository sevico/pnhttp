package pnhttp

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

// DNSCacheConfig enables positive DNS caching on each configured source route.
// Zero values select a one-minute upper bound and 256 entries per route.
type DNSCacheConfig struct {
	MaxTTL     time.Duration // Upper bound when following DNS TTLs. Defaults to one minute.
	MaxEntries int           // Maximum entries per route. Defaults to 256.

	// MaxAddressAge explicitly enables reusing positive addresses for this long
	// after a DNS answer, overriding its TTL and MaxTTL. Zero follows DNS TTLs.
	// A zero-TTL answer is always used only for the current lookup.
	MaxAddressAge time.Duration
}

type dnsKey struct {
	server   string
	question string // Includes flags, query type and EDNS options, excludes the transaction ID.
}

// net.Resolver emits a single uncompressed question. Canonicalize only its
// labels; preserve query flags and EDNS options in the cache key.
func questionKey(server string, packet []byte) dnsKey {
	body := bytes.Clone(packet[2:])
	for off := 10; off < len(body) && body[off] != 0; {
		n := int(body[off])
		off++
		if n > 63 || off+n > len(body) {
			return dnsKey{server, string(packet[2:])}
		}
		for i := off; i < off+n; i++ {
			if body[i] >= 'A' && body[i] <= 'Z' {
				body[i] += 'a' - 'A'
			}
		}
		off += n
	}
	return dnsKey{server, string(body)}
}

type dnsEntry struct {
	key     dnsKey
	answer  []byte
	expires time.Time
}

type dnsCache struct {
	cfg     DNSCacheConfig
	mu      sync.Mutex
	entries map[dnsKey]*list.Element
	pending map[dnsKey]*dnsFlight
	lookups map[lookupKey]*addressLookup
	recent  list.List
}

type dnsFlight struct{ users, version uint64 }

func newDNSCache(cfg DNSCacheConfig) (*dnsCache, error) {
	if cfg.MaxTTL < 0 || cfg.MaxEntries < 0 || cfg.MaxAddressAge < 0 {
		return nil, errors.New("pnhttp: DNS cache limits must be nonnegative")
	}
	if cfg.MaxTTL == 0 {
		cfg.MaxTTL = time.Minute
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = 256
	}
	return &dnsCache{
		cfg:     cfg,
		entries: make(map[dnsKey]*list.Element),
		pending: make(map[dnsKey]*dnsFlight),
		lookups: make(map[lookupKey]*addressLookup),
	}, nil
}

func (c *dnsCache) begin(key dnsKey, fresh bool, lookup *addressLookup) ([]byte, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var hit *dnsEntry
	if e := c.entries[key]; e != nil {
		item := e.Value.(*dnsEntry)
		if !fresh && lookup != nil && lookup.failed != nil {
			// A concurrent refresh may already have replaced the failed
			// answer. Only that newer generation may satisfy this retry.
			fresh = item == lookup.failed || key != lookup.failed.key
		}
		if !time.Now().Before(item.expires) {
			c.remove(e)
		} else if !fresh {
			hit = item
			c.recent.MoveToFront(e)
		}
	}
	if lookup != nil {
		lookup.hit.Store(hit)
	}
	if hit != nil {
		return hit.answer, 0
	}
	f := c.pending[key]
	if f == nil {
		f = &dnsFlight{}
		c.pending[key] = f
	}
	f.users++
	f.version++
	return nil, f.version
}

func (c *dnsCache) end(key dnsKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.pending[key]
	f.users--
	if f.users == 0 {
		delete(c.pending, key)
	}
}

func (c *dnsCache) remove(e *list.Element) {
	delete(c.entries, e.Value.(*dnsEntry).key)
	c.recent.Remove(e)
}

func (c *dnsCache) put(key dnsKey, version uint64, answer []byte, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A late reply to an older lookup must not replace the result of a fresh probe.
	if f := c.pending[key]; f == nil || f.version != version {
		return
	}
	if ttl == 0 {
		if e := c.entries[key]; e != nil {
			c.remove(e)
		}
		return
	}
	age := min(ttl, c.cfg.MaxTTL)
	if c.cfg.MaxAddressAge > 0 {
		age = c.cfg.MaxAddressAge
	}
	item := &dnsEntry{key, bytes.Clone(answer), time.Now().Add(age)}
	if e := c.entries[key]; e != nil {
		e.Value = item
		c.recent.MoveToFront(e)
		return
	}
	if len(c.entries) >= c.cfg.MaxEntries {
		c.remove(c.recent.Back())
	}
	c.entries[key] = c.recent.PushFront(item)
}

type dnsDialFunc func(context.Context, string, string) (net.Conn, error)

// Cache actual DNS questions below net.Resolver so hosts files, search suffixes,
// split DNS, server ordering and UDP truncation retain their normal behavior.
func (c *dnsCache) dial(upstream dnsDialFunc, fresh bool) dnsDialFunc {
	return func(ctx context.Context, network, server string) (net.Conn, error) {
		x := &dnsExchange{ctx: ctx, dial: upstream, network: network, server: server, cache: c, fresh: fresh}
		if network == "udp" || network == "udp4" || network == "udp6" {
			return &dnsPacketExchange{x}, nil
		}
		x.stream = true
		return x, nil
	}
}

// net.Resolver opens one connection per exchange. Defer opening the real
// socket until Write supplies the question, so hits also work with DNS over TCP.
type dnsExchange struct {
	ctx                         context.Context
	dial                        dnsDialFunc
	network, server             string
	cache                       *dnsCache
	stream, fresh               bool
	conn                        net.Conn
	readDeadline, writeDeadline time.Time
	key                         dnsKey
	id                          uint16
	version                     uint64
	question                    dnsmessage.Question
	reply                       *bytes.Reader
}

func (x *dnsExchange) Write(p []byte) (int, error) {
	query := p
	if x.stream && len(p) >= 2 {
		query = p[2:]
	}
	var parser dnsmessage.Parser
	header, err := parser.Start(query)
	if err == nil && !header.Response {
		q, err := parser.Question()
		if err == nil && q.Class == dnsmessage.ClassINET && (q.Type == dnsmessage.TypeA || q.Type == dnsmessage.TypeAAAA) && parser.SkipQuestion() == dnsmessage.ErrSectionDone {
			x.id, x.question = header.ID, q
			x.key = questionKey(x.server, query)
			lookup, _ := x.ctx.Value(lookupContextKey{}).(*addressLookup)
			answer, version := x.cache.begin(x.key, x.fresh, lookup)
			x.version = version
			if answer != nil {
				frame := bytes.Clone(answer)
				binary.BigEndian.PutUint16(frame, x.id)
				if x.stream {
					frame = append(binary.BigEndian.AppendUint16(nil, uint16(len(frame))), frame...)
				}
				x.reply = bytes.NewReader(frame)
				return len(p), nil
			}
		}
	}
	x.conn, err = x.dial(x.ctx, x.network, x.server)
	if err != nil {
		return 0, err
	}
	if err = x.conn.SetReadDeadline(x.readDeadline); err == nil {
		err = x.conn.SetWriteDeadline(x.writeDeadline)
	}
	if err != nil {
		return 0, err
	}
	return x.conn.Write(p)
}

func (x *dnsExchange) Read(p []byte) (int, error) {
	if x.reply != nil {
		tooLarge := !x.stream && x.reply.Len() > len(p)
		n, err := x.reply.Read(p)
		if tooLarge && n >= 12 {
			p[2] |= 0x02 // TC: let net.Resolver retrieve the cached full answer over TCP.
		}
		return n, err
	}
	if x.conn == nil {
		return 0, net.ErrClosed
	}
	if !x.stream || x.key.question == "" {
		n, err := x.conn.Read(p)
		if err == nil && x.key.question != "" {
			x.remember(p[:n])
		}
		return n, err
	}
	var size [2]byte
	if _, err := io.ReadFull(x.conn, size[:]); err != nil {
		return 0, err
	}
	frame := make([]byte, 2+int(binary.BigEndian.Uint16(size[:])))
	copy(frame, size[:])
	if _, err := io.ReadFull(x.conn, frame[2:]); err != nil {
		return 0, err
	}
	x.remember(frame[2:])
	x.reply = bytes.NewReader(frame)
	return x.reply.Read(p)
}

func (x *dnsExchange) remember(packet []byte) {
	var m dnsmessage.Message
	if err := m.Unpack(packet); err != nil || !m.Response || m.Truncated || m.ID != x.id || m.OpCode != 0 || len(m.Questions) != 1 {
		return
	}
	q := m.Questions[0]
	if q.Type != x.question.Type || q.Class != x.question.Class || !strings.EqualFold(q.Name.String(), x.question.Name.String()) {
		return
	}
	rcode := m.RCode
	for _, rr := range m.Additionals {
		if rr.Header.Type == dnsmessage.TypeOPT {
			rcode = rr.Header.ExtendedRCode(m.RCode)
		}
	}
	if rcode == dnsmessage.RCodeNameError {
		x.cache.put(x.key, x.version, nil, 0)
		return
	}
	if rcode != dnsmessage.RCodeSuccess {
		return
	}
	var found bool
	ttl := uint32(1<<31 - 1)
	for _, rr := range m.Answers {
		h := rr.Header
		if h.Type != dnsmessage.TypeA && h.Type != dnsmessage.TypeAAAA && h.Type != dnsmessage.TypeCNAME {
			continue
		}
		if h.Class != dnsmessage.ClassINET {
			return
		}
		found = found || h.Type == x.question.Type
		ttl = min(ttl, h.TTL)
		if h.TTL > 1<<31-1 {
			ttl = 0
		}
	}
	if !found {
		ttl = 0
	}
	x.cache.put(x.key, x.version, packet, time.Duration(ttl)*time.Second)
}

func (x *dnsExchange) Close() error {
	if x.version != 0 {
		x.cache.end(x.key)
		x.version = 0
	}
	if x.conn != nil {
		return x.conn.Close()
	}
	return nil
}

func (x *dnsExchange) LocalAddr() net.Addr {
	if x.conn != nil {
		return x.conn.LocalAddr()
	}
	return nil
}

func (x *dnsExchange) RemoteAddr() net.Addr {
	if x.conn != nil {
		return x.conn.RemoteAddr()
	}
	return nil
}

func (x *dnsExchange) SetDeadline(t time.Time) error {
	x.readDeadline, x.writeDeadline = t, t
	if x.conn != nil {
		return x.conn.SetDeadline(t)
	}
	return nil
}

func (x *dnsExchange) SetReadDeadline(t time.Time) error {
	x.readDeadline = t
	if x.conn != nil {
		return x.conn.SetReadDeadline(t)
	}
	return nil
}

func (x *dnsExchange) SetWriteDeadline(t time.Time) error {
	x.writeDeadline = t
	if x.conn != nil {
		return x.conn.SetWriteDeadline(t)
	}
	return nil
}

// net.Resolver uses net.PacketConn to distinguish datagrams from TCP framing.
type dnsPacketExchange struct{ *dnsExchange }

func (x *dnsPacketExchange) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := x.Read(p)
	return n, x.RemoteAddr(), err
}

func (x *dnsPacketExchange) WriteTo(p []byte, _ net.Addr) (int, error) { return x.Write(p) }
