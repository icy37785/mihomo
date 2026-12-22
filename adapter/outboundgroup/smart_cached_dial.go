package outboundgroup

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

// Only coordinator-confirmed business dials update this history. URL tests,
// canceled losers and request-policy errors cannot change it.
type smartDialHealth struct {
	mu          sync.Mutex
	progressive bool
	pending     map[deliveryKey]int
	targets     *lru.LruCache[deliveryKey, targetFailures]
	delivery    *lru.LruCache[deliveryKey, deliveryState]
	members     []C.Proxy
	pruned      time.Time
	nodes       map[string]smartDialSample
	hops        map[string]smartDialSample
}
type smartDialSample struct {
	node             string
	started, until   time.Time
	trial, recovered time.Time
	level, proofs    int
}

func (s *Smart) businessHealth() *smartDialHealth {
	if s.adaptive != nil {
		return &s.adaptive.health
	}
	return &s.dialHealth
}

func smartHop(p C.Proxy) string {
	if v, ok := p.(interface{ SmartDialerProxy() string }); ok {
		return v.SmartDialerProxy()
	}
	return ""
}

func (h *smartDialHealth) record(members []C.Proxy, p C.Proxy, start time.Time, success bool) {
	h.recordAt(members, p, start, success, time.Now())
}

var dialBackoff = [...]time.Duration{time.Minute, 3 * time.Minute, 10 * time.Minute, 30 * time.Minute}

func (r *smartDialSample) cool(now time.Time) {
	if r.level < len(dialBackoff) {
		r.level++
	}
	r.until = now.Add(dialBackoff[r.level-1])
	r.trial = time.Time{}
	r.proofs = 0
	r.recovered = time.Time{}
}

func (h *smartDialHealth) recordAt(members []C.Proxy, p C.Proxy, start time.Time, success bool, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.nodes == nil || !h.progressive && !sameRecoveryMembers(h.members, members) {
		if !h.progressive {
			h.members = members
		}
		h.nodes = make(map[string]smartDialSample)
		h.hops = make(map[string]smartDialSample)
	}
	node := routeID(p)
	if h.progressive {
		if now.Sub(h.pruned) >= time.Minute {
			for _, records := range []map[string]smartDialSample{h.nodes, h.hops} {
				for k, v := range records {
					if now.Sub(v.started) > time.Hour {
						delete(records, k)
					}
				}
			}
			h.pruned = now
		}
	}
	update := func(history map[string]smartDialSample, key string, shared bool) {
		if key == "" {
			return
		}
		last := history[key]
		if start.Before(last.started) || start.Equal(last.started) && !success {
			return
		}
		if h.progressive && !shared {
			// A burst of overlapping timeouts is one episode. Opening a socket
			// during probation cannot restore the exit without a real response.
			if !last.until.IsZero() {
				if start.Before(last.until) || success {
					return
				}
				last.started = start
				last.cool(now)
				history[key] = last
				return
			}
			if !last.recovered.IsZero() && now.Sub(last.recovered) > 30*time.Minute {
				last = smartDialSample{}
			}
			next := smartDialSample{started: start, level: last.level, recovered: last.recovered}
			if !success {
				next.node = node
				if last.node != "" && start.Sub(last.started) <= time.Minute {
					next.cool(now)
				}
			}
			history[key] = next
			return
		}
		next := smartDialSample{started: start}
		if !success {
			next.node = node
			if last.node != "" && start.Sub(last.started) <= time.Minute && (!shared || last.node != node || start.Before(last.until)) {
				next.until = now.Add(time.Minute)
			}
		}
		history[key] = next
	}
	update(h.nodes, node, false)
	update(h.hops, smartHop(p), true)
}

// Permit at most one new request per ten seconds for a recovering exit.
// A lost race or missing close receipt expires without a false success.
func (h *smartDialHealth) admitTrial(members []C.Proxy, node string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.progressive && !sameRecoveryMembers(h.members, members) {
		return true
	}
	r := h.nodes[node]
	if r.until.IsZero() {
		return true
	}
	if now.Before(r.until) || now.Sub(r.trial) < 10*time.Second {
		return false
	}
	r.trial = now
	h.nodes[node] = r
	return true
}

func (h *smartDialHealth) confirm(members []C.Proxy, node string, start time.Time, success bool, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.progressive && !sameRecoveryMembers(h.members, members) {
		return
	}
	r := h.nodes[node]
	if r.until.IsZero() || r.trial.IsZero() || start.Before(r.until) || !start.After(r.started) {
		return
	}
	r.started = start
	if !success {
		r.cool(now)
	} else {
		r.proofs++
		if r.proofs >= 2 {
			r = smartDialSample{started: start, level: r.level, recovered: now}
		}
	}
	h.nodes[node] = r
}

func (h *smartDialHealth) delayed(members []C.Proxy, p C.Proxy, now time.Time) bool {
	id := routeID(p)
	return h.delayedID(members, id, smartHop(p), now)
}
func (h *smartDialHealth) delayedID(members []C.Proxy, id, hop string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return (h.progressive || sameRecoveryMembers(h.members, members)) && (now.Before(h.nodes[id].until) || now.Before(h.hops[hop].until))
}

// Keep degraded paths available when no independent healthy route remains.
func (s *Smart) orderBusinessTCP(ctx context.Context, members, pool []C.Proxy) []C.Proxy {
	if len(pool) < 2 {
		return pool
	}
	var later []C.Proxy
	var ready []C.Proxy
	now := time.Now()
	for i, p := range pool {
		if s.businessHealth().delayed(members, p, now) || s.sharedFailedHop(ctx, p) {
			if later == nil {
				ready = make([]C.Proxy, i, len(pool))
				copy(ready, pool[:i])
			}
			later = append(later, p)
		} else if later != nil {
			ready = append(ready, p)
		}
	}
	if len(later) == 0 || len(ready) == 0 {
		return pool
	}
	return append(ready, later...)
}

// Build the alternate list only when the cached connection stalls or fails.
func (s *Smart) cachedAlternates(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy, choice *smartExternalChoice) []C.Proxy {
	if ctx.Err() != nil || s.selected.Load() != "" || !sameRecoveryMembers(s.GetProxies(false), members) {
		return nil
	}
	pool = s.downloadCandidates(m, pool)
	audit := choice.audit
	if audit != nil {
		for _, k := range []string{"blocked", "target_blocked", "unhealthy", "exit_deferred", "aliases", "below_weight"} {
			delete(audit, k)
		}
		audit["after_download"] = len(pool)
	}
	eligible := s.eligibleAudited(m, pool, false, audit)
	names, weights := s.rankedNames(m, false, pool)
	if audit != nil {
		audit["history"] = len(names)
		for i, w := range weights {
			if i < len(names) && eligible[names[i]] != nil && w < smart.AllowedWeight {
				audit["below_weight"]++
			}
		}
	}
	ranked, _ := s.filterProxies(m, m.WildcardTarget, names, weights, pool, len(pool), false, nil)
	return s.distinctAlternates(ctx, m, members, pool, first, choice, eligible, ranked)
}

// Only the historical ranking is relaxed. The strict eligibility check,
// request-specific exclusions and the original membership remain binding.
func (s *Smart) distinctAlternates(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy, choice *smartExternalChoice, eligible map[string]C.Proxy, ranked []C.Proxy) []C.Proxy {
	var other, shared []C.Proxy
	hop := smartHop(first)
	ids := s.routes(members).ids
	seen := map[string]bool{routeID(first): true}
	if choice.proxy != nil {
		seen[routeID(choice.proxy)] = true
	}
	add := func(list []C.Proxy) {
		for _, p := range list {
			if p.Name() == first.Name() || choice.isExternal(p) || eligible[p.Name()] == nil {
				continue
			}
			id := ids[p.Name()]
			if seen[id] {
				if choice.audit != nil {
					choice.audit["aliases"]++
				}
				continue
			}
			seen[id] = true
			if hop != "" && hop == smartHop(p) {
				shared = append(shared, p)
			} else {
				other = append(other, p)
			}
		}
	}
	add(ranked)
	fresh := false
	if len(other)+len(shared) == 0 {
		for name := range eligible {
			if !seen[ids[name]] {
				fresh = true
				break
			}
		}
	}
	if fresh {
		if choice.audit != nil {
			delete(choice.audit, "aliases")
		}
		rescue, _ := s.filterProxies(m, m.WildcardTarget, nil, nil, pool, len(pool), false, nil)
		add(rescue)
		if choice.audit != nil {
			choice.audit["rescued"] = len(other) + len(shared)
		}
	}
	if s.adaptive == nil {
		scope := businessScope(m)
		s.preferAlternates(scope, ids, other)
		s.preferAlternates(scope, ids, shared)
	}
	candidates := s.orderBusinessTCP(ctx, members, append(other, shared...))
	if len(candidates) > 2 {
		candidates = candidates[:2]
	}
	if choice.audit != nil {
		choice.audit["alternates"] = len(candidates)
	}
	return candidates
}

// Keep the first ranked representative of each route. The original slice
// may be shared with the membership snapshot and must stay immutable.
func distinctTCPRoutes(ids map[string]string, ranked []C.Proxy) []C.Proxy {
	seen := make(map[string]bool, len(ranked))
	var unique []C.Proxy
	for i, p := range ranked {
		id := ids[p.Name()]
		if seen[id] {
			if unique == nil {
				unique = make([]C.Proxy, i, len(ranked))
				copy(unique, ranked[:i])
			}
			continue
		}
		seen[id] = true
		if unique != nil {
			unique = append(unique, p)
		}
	}
	if unique == nil {
		return ranked
	}
	return unique
}
