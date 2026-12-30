package httpapi

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"
)

// rateLimiter is a per-client token bucket. Bundle requests cost more than
// coarse ones, and deeper bundles cost the most (a z14 bundle is 256 upstream
// reads), so abusive fine traffic is throttled harder than ordinary panning.
//
// Time is injectable for tests. Buckets are reclaimed lazily on access; a
// background sweep bounds memory under churn.
type rateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	rate    float64 // tokens per second
	burst   float64
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newRateLimiter(ratePerSec, burst float64, now func() time.Time) *rateLimiter {
	if now == nil {
		now = time.Now
	}
	return &rateLimiter{
		buckets: make(map[string]*bucket),
		rate:    ratePerSec,
		burst:   burst,
		now:     now,
	}
}

// allow deducts cost tokens for client, refilling by elapsed time. It returns
// false when the client is over budget.
func (r *rateLimiter) allow(client string, cost float64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	b, ok := r.buckets[client]
	if !ok {
		b = &bucket{tokens: r.burst, last: now}
		r.buckets[client] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * r.rate
		if b.tokens > r.burst {
			b.tokens = r.burst
		}
		b.last = now
	}
	if b.tokens < cost {
		return false
	}
	b.tokens -= cost
	return true
}

// sweep drops buckets that have fully refilled and gone idle, bounding memory.
func (r *rateLimiter) sweep() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for k, b := range r.buckets {
		if now.Sub(b.last) > 10*time.Minute {
			delete(r.buckets, k)
		}
	}
}

// clientIP is the socket peer, the only address a client cannot choose.
func clientIP(req *http.Request) string {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		return req.RemoteAddr
	}
	return host
}

// clientKey is the rate-limit key. Behind an ingress the socket peer is the
// ingress, so without TrustedProxies every user shares its few buckets. When
// the peer is a trusted proxy the key is the last X-Forwarded-For address that
// is not itself a trusted proxy: each proxy appends the peer it saw, so that
// entry was written by a proxy we trust, and anything left of it is whatever
// the client sent. A direct peer's headers are never read.
func (s *Server) clientKey(req *http.Request) string {
	peer := clientIP(req)
	if len(s.cfg.TrustedProxies) == 0 || !s.trustedProxy(peer) {
		return peer
	}
	hops := strings.Split(strings.Join(req.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		hop := strings.TrimSpace(hops[i])
		addr, err := netip.ParseAddr(hop)
		if err != nil {
			break // a proxy we trust did not write this; stop believing the list
		}
		if !s.trustedProxy(hop) {
			return addr.Unmap().String()
		}
	}
	return peer
}

func (s *Server) trustedProxy(host string) bool {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	for _, p := range s.cfg.TrustedProxies {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// ParseTrustedProxies reads a comma-separated list of CIDRs or addresses.
func ParseTrustedProxies(list string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if p, err := netip.ParsePrefix(item); err == nil {
			out = append(out, p.Masked())
			continue
		}
		addr, err := netip.ParseAddr(item)
		if err != nil {
			return nil, fmt.Errorf("trusted proxy %q is not a CIDR or address", item)
		}
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return out, nil
}
