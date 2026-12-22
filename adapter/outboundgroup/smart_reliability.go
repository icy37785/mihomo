package outboundgroup

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	C "github.com/metacubex/mihomo/constant"
)

// Age observations by wall time even while a busy route keeps receiving traffic.
// Two-minute buckets bound the memory of both old successes and old failures.
const deliveryInterval = 2 * time.Minute

type deliveryBucket struct {
	epoch            int64
	samples, replies int
	loss, cost       float64
	slow             int
}
type serviceHistory struct {
	issue   time.Time
	buckets [6]deliveryBucket
}
type deliveryEstimate struct {
	samples, replies int
	loss, risk, cost float64
	slowRate         float64
}

func (r *serviceHistory) observe(d *smartDelivery, now time.Time) {
	cost := 0.
	switch d.Outcome {
	case "response":
	case "no_response", "transport_error", "handshake_error":
		cost = 1
	case "response_then_error":
		if d.establishedTransfer() {
			return
		}
		cost = .25
	default:
		return
	}
	if cost > 0 {
		if d.started.Before(r.issue) {
			return
		}
		r.issue = now
	}
	epoch := now.Unix() / int64(deliveryInterval/time.Second)
	b := &r.buckets[epoch%int64(len(r.buckets))]
	if b.epoch != epoch {
		*b = deliveryBucket{epoch: epoch}
	}
	b.samples++
	b.loss += cost
	if d.Outcome == "response" && d.FirstResponseMS != nil {
		b.replies++
		// SelectionMS includes the head start granted to a different
		// route. Only charge this endpoint for its own dial and first read.
		elapsed := math.Min(float64(d.TCPDialMS), 3000) + math.Min(float64(*d.FirstResponseMS), 3000)
		b.cost += elapsed
		if elapsed >= 1000 {
			b.slow++
		}
	}
}

func (r *serviceHistory) estimate(now time.Time) (e deliveryEstimate) {
	epoch := now.Unix() / int64(deliveryInterval/time.Second)
	var total, replies float64
	for _, b := range r.buckets {
		age := epoch - b.epoch
		if b.samples == 0 || age < 0 || age >= int64(len(r.buckets)) {
			continue
		}
		weight := 1 / float64(uint64(1)<<uint(age))
		e.samples += b.samples
		e.replies += b.replies
		e.loss += b.loss
		e.risk += weight * b.loss
		total += weight * float64(b.samples)
		e.cost += weight * b.cost
		e.slowRate += weight * float64(b.slow)
		replies += weight * float64(b.replies)
	}
	if total > 0 {
		e.risk /= total
	}
	if replies > 0 {
		e.cost /= replies
		e.slowRate /= replies
	}
	return
}

// Return true only for a measured improvement within one business policy.
// A single slow request, a probe, or an unknown endpoint cannot qualify.
func (a deliveryEstimate) prefers(b deliveryEstimate) bool {
	if a.samples < 16 || b.samples < 16 {
		return false
	}
	if a.loss >= 3 && a.risk >= .02 && b.risk < a.risk/2 && (a.risk >= .04 || b.samples >= 64) {
		return true
	}
	return a.replies >= 12 && b.replies >= 12 && a.cost >= 500 && b.cost*2 < a.cost && b.risk < .02 && b.risk <= a.risk
}

type deliveryPlan struct {
	preferred C.Proxy
	deferred  map[string]bool
}

func (p deliveryPlan) candidates(list []C.Proxy) []C.Proxy {
	if len(p.deferred) == 0 {
		return list
	}
	keep := make([]C.Proxy, 0, len(list))
	for _, v := range list {
		if !p.deferred[v.Name()] {
			keep = append(keep, v)
		}
	}
	return keep
}

// Compute the preference and its exclusions together. The initial ranking,
// external selection and lazy reserves must see the same eligible paths.
func (s *Smart) planDelivery(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy) (plan deliveryPlan) {
	h := s.businessHealth()
	now := time.Now()
	scope := businessScope(m)
	current := routeID(first)
	h.mu.Lock()
	if h.delivery == nil {
		h.mu.Unlock()
		return
	}
	state, _ := h.delivery.Get(deliveryKey{id: current, service: scope})
	route, _ := h.delivery.Get(deliveryKey{id: current})
	h.mu.Unlock()
	native := state.history.estimate(now)
	bulk := (state.downloads != nil || smartRequestPurpose(m) == "download") && streamScope(m) == "" && now.Sub(route.bulkSuccess) > 15*time.Minute
	if native.samples < 16 && !bulk {
		return
	}
	ids := s.routes(members).ids
	tier := s.getPriorityFactor(first.Name())
	type candidate struct {
		proxy C.Proxy
		score deliveryEstimate
		bulk  bool
	}
	var candidates []candidate
	h.mu.Lock()
	for _, p := range pool {
		id := ids[p.Name()]
		if id == current {
			continue
		}
		v, known := h.delivery.Get(deliveryKey{id: id, service: scope})
		proven := false
		if bulk {
			shared, _ := h.delivery.Get(deliveryKey{id: id})
			proven = now.Sub(shared.bulkSuccess) <= 15*time.Minute && !shared.downloads.probation(now)
		}
		if known || proven {
			candidates = append(candidates, candidate{p, v.history.estimate(now), proven})
		}
	}
	h.mu.Unlock()
	best := native
	var eligible map[string]C.Proxy
	for _, c := range candidates {
		p, score := c.proxy, c.score
		name := p.Name()
		if s.getPriorityFactor(name) != tier {
			continue
		}
		download := c.bulk && (score.samples < 16 || score.risk < .02)
		if !native.prefers(score) && !download {
			continue
		}
		if eligible == nil {
			eligible = s.eligibleMembers(m, s.downloadCandidates(m, pool), false)
		}
		if eligible[name] == nil || s.sharedFailedHop(ctx, p) || h.delayed(members, p, now) {
			continue
		}
		if plan.preferred == nil || score.risk < best.risk || score.risk == best.risk && score.replies >= 12 && score.cost < best.cost {
			plan.preferred, best = p, score
		}
	}
	// Defer impaired paths for the first round only. A tunnel retry can still
	// reach them when the measured replacement itself becomes unavailable.
	if m.SmartAttempt > 1 {
		return
	}
	deferRoute := func(p C.Proxy) {
		if plan.deferred == nil {
			plan.deferred = make(map[string]bool)
		}
		plan.deferred[p.Name()] = true
	}
	if native.prefers(best) {
		for _, p := range pool {
			if ids[p.Name()] == current {
				deferRoute(p)
			}
		}
	}
	for _, c := range candidates {
		if c.score.prefers(best) && s.getPriorityFactor(c.proxy.Name()) == tier {
			deferRoute(c.proxy)
		}
	}
	return
}

// The success distribution estimates the head start, never a dial deadline.
type connectWindow struct {
	samples    [24]time.Duration
	size, next int
}

func (s *Smart) connectHistory() *lru.LruCache[string, connectWindow] {
	s.connectOnce.Do(func() {
		s.connectWindows = lru.New(lru.WithSize[string, connectWindow](1024), lru.WithAge[string, connectWindow](900))
	})
	return s.connectWindows
}
func (s *Smart) noteConnect(p C.Proxy, ms int64) {
	if ms <= 0 {
		return
	}
	s.connectHistory().Compute(routeID(p), func(w connectWindow, _ bool) (connectWindow, bool) {
		w.samples[w.next] = time.Duration(ms) * time.Millisecond
		w.next = (w.next + 1) % len(w.samples)
		if w.size < len(w.samples) {
			w.size++
		}
		return w, false
	})
}
func (s *Smart) hedgeDelay(m *C.Metadata, p C.Proxy) time.Duration {
	wait := s.dialTimeout(m, p, 350*time.Millisecond)
	if w, ok := s.connectHistory().Get(routeID(p)); ok && w.size >= 8 {
		values := w.samples[:w.size]
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		wait = values[(w.size*4-1)/5] + 50*time.Millisecond
		if wait > 750*time.Millisecond {
			wait = 750 * time.Millisecond
		}
	}
	if wait < 100*time.Millisecond {
		return 100 * time.Millisecond
	}
	return wait
}

const pendingThreshold = 8

func canSpreadDelivery(m *C.Metadata) bool {
	if m.SmartAttempt > 1 || streamScope(m) != "" {
		return false
	}
	purpose := smartRequestPurpose(m)
	return purpose != "download" && purpose != "media"
}

// A dial occupies a slot until its first read, terminal failure or close.
// This is transient load, never a negative sample in the delivery history.
type pendingDelivery struct {
	health *smartDialHealth
	key    deliveryKey
	once   sync.Once
	expiry *time.Timer
}

func (p *pendingDelivery) release() {
	if p == nil {
		return
	}
	if p.expiry != nil {
		p.expiry.Stop()
	}
	p.expire()
}

func (p *pendingDelivery) expire() {
	p.once.Do(func() {
		h := p.health
		h.mu.Lock()
		h.removePending(p.key)
		h.mu.Unlock()
	})
}

// Caller owns the reservation until it hands the connection to the tunnel.
func (p *pendingDelivery) handoff(id string) {
	// Idle and upload-only connections cannot occupy a slot indefinitely.
	if id != p.key.id {
		h := p.health
		h.mu.Lock()
		h.removePending(p.key)
		p.key.id = id
		h.pending[p.key]++
		h.mu.Unlock()
	}
	p.expiry = time.AfterFunc(C.DefaultTCPTimeout, p.expire)
}

func (h *smartDialHealth) removePending(k deliveryKey) {
	h.pending[k]--
	if h.pending[k] == 0 {
		delete(h.pending, k)
	}
}

// A lightly loaded peer can still be a poor substitute. Require enough
// replies to distinguish repeated stalls from an isolated slow response.
func (e deliveryEstimate) canOffloadFrom(primary deliveryEstimate) bool {
	if e.replies < 3 || e.risk >= .02 || e.cost >= 500 {
		return false
	}
	if e.replies >= 12 && e.slowRate >= .10 && e.slowRate > primary.slowRate {
		return false
	}
	return primary.replies < 12 || e.cost <= math.Max(250, 2*primary.cost)
}

func (s *Smart) reserveDelivery(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy) (*pendingDelivery, C.Proxy, int) {
	h := s.businessHealth()
	key := deliveryKey{id: routeID(first), service: businessScope(m)}
	ticket := &pendingDelivery{health: h, key: key}
	h.mu.Lock()
	if h.pending == nil {
		h.pending = make(map[deliveryKey]int)
	}
	prior := h.pending[key]
	h.pending[key]++
	check := prior >= pendingThreshold && h.delivery != nil
	h.mu.Unlock()
	if !check {
		return ticket, nil, prior
	}

	// Do not hold the health lock during provider checks. Recheck load under
	// that lock when assigning the slot so a burst cannot stampede the peer.
	now := time.Now()
	tier, hop := s.getPriorityFactor(first.Name()), smartHop(first)
	ids := s.routes(members).ids
	eligible := s.eligibleMembers(m, s.downloadCandidates(m, pool), false)
	type candidate struct {
		proxy C.Proxy
		key   deliveryKey
		load  int
		cost  float64
	}
	var peers []candidate
	for _, p := range pool {
		name := p.Name()
		if eligible[name] == nil || ids[name] == key.id || s.getPriorityFactor(name) != tier {
			continue
		}
		via := smartHop(p)
		if hop != "" && via == hop || s.sharedFailedHop(ctx, p) || h.delayedID(members, ids[name], via, now) {
			continue
		}
		peers = append(peers, candidate{proxy: p, key: deliveryKey{id: ids[name], service: key.service}})
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	load := h.pending[key] - 1
	if load < pendingThreshold {
		return ticket, nil, prior
	}
	primary, _ := h.delivery.Get(key)
	baseline := primary.history.estimate(now)
	minimum := load
	qualified := peers[:0]
	fastest := math.Inf(1)
	for _, c := range peers {
		k := c.key
		c.load = h.pending[k]
		if c.load >= load {
			continue
		}
		state, ok := h.delivery.Get(k)
		if !ok {
			continue
		}
		score := state.history.estimate(now)
		if !score.canOffloadFrom(baseline) {
			continue
		}
		if c.load < minimum {
			minimum = c.load
		}
		c.cost = score.cost
		qualified = append(qualified, c)
	}
	// Anchor the comparison to the global minimum so a sequence of
	// marginal improvements cannot walk back up to an overloaded peer.
	for _, c := range qualified {
		if c.load <= minimum+1 {
			fastest = math.Min(fastest, c.cost)
		}
	}
	var best candidate
	for _, c := range qualified {
		if c.load > minimum+1 || c.cost > fastest*1.10 {
			continue
		}
		if best.proxy == nil || c.load < best.load || c.load == best.load && c.cost < best.cost {
			best = c
		}
	}
	peer, selected := best.proxy, best.key
	if peer != nil {
		h.removePending(key)
		ticket.key = selected
		h.pending[selected]++
	}
	return ticket, peer, prior
}

// Only two alternates can start. Compare each slot within its priority and
// path class, preserving the native order when the evidence is inconclusive.
func (s *Smart) preferAlternates(scope string, ids map[string]string, list []C.Proxy) {
	if len(list) < 2 {
		return
	}
	h := s.businessHealth()
	now := time.Now()
	h.mu.Lock()
	if h.delivery == nil {
		h.mu.Unlock()
		return
	}
	scores := make([]deliveryEstimate, len(list))
	for i, p := range list {
		if v, ok := h.delivery.Get(deliveryKey{id: ids[p.Name()], service: scope}); ok {
			scores[i] = v.history.estimate(now)
		}
	}
	h.mu.Unlock()
	for i := 0; i < 2 && i+1 < len(list); i++ {
		best := i
		for j := i + 1; j < len(list); j++ {
			if scores[best].prefers(scores[j]) && s.getPriorityFactor(list[i].Name()) == s.getPriorityFactor(list[j].Name()) {
				best = j
			}
		}
		list[i], list[best] = list[best], list[i]
		scores[i], scores[best] = scores[best], scores[i]
	}
}
