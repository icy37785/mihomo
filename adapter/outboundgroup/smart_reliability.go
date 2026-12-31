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
	epoch             int64
	samples, replies  int
	loss, cost        float64
	slow, independent int
}
type serviceHistory struct {
	issue, lastStall    time.Time
	lastReply, provenAt time.Time
	stallRequest        string
	buckets             [6]deliveryBucket
}
type deliveryEstimate struct {
	samples, replies int
	loss, risk, cost float64
	slowRate         float64
	independent      int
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
		r.provenAt = time.Time{}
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
		r.lastReply = now
		// SelectionMS includes the head start granted to a different
		// route. Only charge this endpoint for its own dial and first read.
		elapsed := math.Min(float64(d.TCPDialMS), 3000) + math.Min(float64(*d.FirstResponseMS), 3000)
		b.cost += elapsed
		if elapsed >= 1000 {
			r.provenAt = time.Time{}
			b.slow++
			if !d.started.Before(r.lastStall) && (d.RequestID == "" || r.stallRequest != d.RequestID) {
				b.independent++
				r.lastStall, r.stallRequest = now, d.RequestID
			}
		} else if elapsed < 500 && !d.started.Before(r.issue) && r.estimate(now).reliable() {
			r.provenAt = now
		}
	}
}

// Historical evidence may break a trial tie, never restore a score.
func (r *serviceHistory) rediscover(now time.Time) bool {
	return !r.provenAt.IsZero() && now.Sub(r.provenAt) < time.Hour && now.Sub(r.lastReply) >= time.Duration(len(r.buckets))*deliveryInterval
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
		e.independent += b.independent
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

// Only real replies from the same service qualify. A probe supplies
// neither the sample count nor the delivery cost.
func (e deliveryEstimate) reliable() bool {
	return e.replies >= 12 && e.cost < 500 && e.risk < .02 && e.slowRate < .1
}

func (e deliveryEstimate) degraded() bool {
	return e.independent >= 3 && (e.slowRate >= .25 || e.slowRate >= .10 && e.cost >= 500)
}

func (e deliveryEstimate) stalling() bool {
	return e.independent >= 3 && e.slowRate >= .25
}

// A small sample may change the head start only. Never evict the incumbent
// on this evidence, or send traffic to an unmeasured primary.
func (e deliveryEstimate) relativeTo(native deliveryEstimate, cold bool) bool {
	if e.replies < 6 || e.cost >= 900 || e.risk >= .02 || e.slowRate >= .15 {
		return false
	}
	return cold || e.cost <= native.cost*.75 && e.slowRate*2 <= native.slowRate
}

type deliveryPlan struct {
	relative, trial, rediscovery bool
	reason                       string
	native, replacement          deliveryEstimate
	probation, cold              bool
	preferred                    C.Proxy
	deferred                     map[string]bool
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

// A target-specific skip protects the cached entry, not its aliases. Use
// one exclusion set for the initial dial, ranking and any lazy reserves.
func (s *Smart) replacementCandidates(m *C.Metadata, members, selected, pool []C.Proxy, cached string) ([]C.Proxy, []C.Proxy, bool) {
	ids := s.routes(members).ids
	skipped := ids[cached]
	exclude := deliveryPlan{deferred: map[string]bool{cached: true}}
	for _, p := range pool {
		if ids[p.Name()] == skipped {
			exclude.deferred[p.Name()] = true
		}
	}
	candidates, remaining := exclude.candidates(selected), exclude.candidates(pool)
	if len(candidates) == 0 {
		// Cached alternatives can all identify the same exit. Rebuild from
		// eligible members without relaxing host or download exclusions.
		eligible := s.eligibleMembers(m, remaining, false)
		if len(eligible) == 0 {
			return selected, pool, false
		}
		ranked, _ := s.filterProxies(m, m.WildcardTarget, nil, nil, remaining, maxSelected, false, nil)
		for _, p := range ranked {
			if eligible[p.Name()] != nil {
				candidates = append(candidates, p)
			}
		}
		if len(candidates) == 0 {
			return selected, pool, false
		}
	}
	return candidates, remaining, true
}

// Compute the preference and its exclusions together. The initial ranking,
// external selection and lazy reserves must see the same eligible paths.
func (s *Smart) planDelivery(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy, cached bool) deliveryPlan {
	return s.planDeliveryAudited(ctx, m, members, pool, first, cached, nil)
}

func (s *Smart) planDeliveryAudited(ctx context.Context, m *C.Metadata, members, pool []C.Proxy, first C.Proxy, cached bool, audit *deliveryAudit) (plan deliveryPlan) {
	h := s.businessHealth()
	now := time.Now()
	scope := businessScope(m)
	current := routeID(first)
	h.mu.Lock()
	if h.delivery == nil {
		h.mu.Unlock()
		plan.reason = "delivery_no_history"
		return
	}
	state, _ := h.delivery.Get(deliveryKey{id: current, service: scope})
	route, _ := h.delivery.Get(deliveryKey{id: current})
	h.mu.Unlock()
	native := state.history.estimate(now)
	plan.native = native
	audit.record(first.Name(), &state.history, native, now)
	interactive := canSpreadDelivery(m) && !s.isBackup(ctx)
	plan.probation = interactive && state.quality.onProbation(now)
	plan.cold = interactive && !cached && native.replies < 3
	compare := plan.probation || plan.cold || interactive && native.degraded()
	bulk := (state.downloads != nil || smartRequestPurpose(m) == "download") && streamScope(m) == "" && now.Sub(route.bulkSuccess) > 15*time.Minute
	if native.samples < 16 && !bulk && !compare {
		plan.reason = "delivery_keep_native"
		return
	}
	ids := s.routes(members).ids
	tier := s.getPriorityFactor(first.Name())
	type candidate struct {
		proxy C.Proxy
		score deliveryEstimate
		bulk  bool
		rank  trialRank
		ready bool
	}
	// A trial may borrow one head start, never a cache entry. Keep
	// downloads, retries, media and configured fallback pools out of it.
	trial := interactive && native.stalling() && !bulk && s.adaptive == nil && s.fallback == nil && s.selected.Load() == "" && now.Sub(state.reserveTrial) >= deliveryTrialInterval
	var candidates []candidate
	var probation bool
	h.mu.Lock()
	for _, p := range pool {
		id := ids[p.Name()]
		if id == current {
			continue
		}
		k := deliveryKey{id: id, service: scope}
		v, known := h.delivery.Get(k)
		proven := false
		if bulk {
			shared, _ := h.delivery.Get(deliveryKey{id: id})
			proven = now.Sub(shared.bulkSuccess) <= 15*time.Minute && !shared.downloads.probation(now)
		}
		if !known && !proven && !trial && audit == nil {
			continue
		}
		score := v.history.estimate(now)
		audit.record(p.Name(), &v.history, score, now)
		if v.quality.onProbation(now) {
			if audit != nil {
				audit.reasons[p.Name()] = "probation"
			}
			probation = true
			continue
		}
		if known || proven || trial {
			candidates = append(candidates, candidate{p, score, proven, trialRank{score.replies, v.history.rediscover(now), v.lastTrial}, h.pending[k] == 0 && v.availableForTrial(now)})
		}
	}
	h.mu.Unlock()
	best := native
	var probe candidate
	var delay uint16
	var sameTier, measured, filtered, cooling bool
	var eligible map[string]C.Proxy
	var reasons map[string]string
	if audit != nil {
		reasons = audit.reasons
	}
	for _, c := range candidates {
		p, score := c.proxy, c.score
		name := p.Name()
		if s.getPriorityFactor(name) != tier {
			if reasons != nil {
				reasons[name] = "priority"
			}
			continue
		}
		sameTier = true
		measured = measured || score.replies >= 6
		download := c.bulk && (score.samples < 16 || score.risk < .02)
		strong := native.prefers(score) || download || compare && score.reliable() && (plan.probation || plan.cold || score.cost < native.cost)
		relative := !strong
		if relative && smartHop(first) != "" && smartHop(first) == smartHop(p) {
			if reasons != nil {
				reasons[name] = "shared_hop"
			}
			continue
		}
		unproven := relative && (!compare || bulk || !score.relativeTo(native, plan.cold))
		if unproven && (!trial || !c.ready || !score.trialEligible()) {
			if reasons != nil {
				reasons[name] = "no_gain"
			}
			continue
		}
		if eligible == nil {
			eligible = s.eligibleWithReasons(m, s.downloadCandidates(m, pool), false, nil, reasons)
		}
		if eligible[name] == nil {
			filtered = true
			continue
		}
		if s.sharedFailedHop(ctx, p) || h.delayed(members, p, now) {
			if reasons != nil {
				reasons[name] = "cooling"
			}
			cooling = true
			continue
		}
		if unproven {
			// Prefer a few clean business replies over probe latency alone.
			ms := p.LastDelayForTestUrl(s.testUrl)
			if ms == 0 {
				ms = 65535
			}
			better := c.rank.better(probe.rank) || c.rank == probe.rank && ms < delay
			if probe.proxy == nil || better {
				probe, delay = c, ms
			}
			continue
		}
		better := score.risk < best.risk || score.risk == best.risk && score.replies >= 6 && (best.replies < 6 || score.cost < best.cost)
		if plan.preferred != nil && plan.relative != relative {
			better = strong
		}
		if plan.preferred == nil || better {
			plan.relative = relative
			plan.preferred, best = p, score
		}
	}
	if plan.preferred == nil && probe.proxy != nil && h.claimTrial(deliveryKey{id: current, service: scope}, routeID(probe.proxy), now, true) {
		plan.trial, plan.preferred, best = true, probe.proxy, probe.score
		plan.rediscovery = probe.rank.former
	}
	plan.replacement = best
	if plan.preferred == nil {
		switch {
		case filtered:
			plan.reason = "delivery_filtered"
		case cooling || probation && !measured:
			plan.reason = "delivery_cooling"
		case !sameTier && len(candidates) > 0:
			plan.reason = "delivery_priority"
		case !measured:
			plan.reason = "delivery_no_history"
		case !compare:
			plan.reason = "delivery_keep_native"
		default:
			plan.reason = "delivery_no_gain"
		}
	}
	// Defer impaired paths for the first round only. A tunnel retry can still
	// reach them when the measured replacement itself becomes unavailable.
	if m.SmartAttempt > 1 || plan.trial {
		return
	}
	deferRoute := func(p C.Proxy) {
		if plan.deferred == nil {
			plan.deferred = make(map[string]bool)
		}
		plan.deferred[p.Name()] = true
	}
	deferSlow := func(e deliveryEstimate) bool {
		return e.prefers(best) || interactive && e.stalling() && best.reliable() && e.cost > best.cost
	}
	if deferSlow(native) && plan.preferred != nil && !plan.probation && !plan.relative {
		for _, p := range pool {
			if ids[p.Name()] == current {
				deferRoute(p)
			}
		}
	}
	for _, c := range candidates {
		if deferSlow(c.score) && s.getPriorityFactor(c.proxy.Name()) == tier {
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
	threshold := pendingThreshold
	if prior > 0 && h.delivery != nil {
		v, _ := h.delivery.Get(key)
		if v.history.estimate(time.Now()).stalling() {
			threshold = 1
		}
	}
	check := prior >= threshold && h.delivery != nil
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
	if load < threshold {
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
		if state.quality.onProbation(now) || !score.canOffloadFrom(baseline) {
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
