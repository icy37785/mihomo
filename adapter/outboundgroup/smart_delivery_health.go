package outboundgroup

import (
	"math/bits"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	C "github.com/metacubex/mihomo/constant"
)

// A service is the outer routing policy (e.g. Telegram), not an individual
// server address. Direct use of a Smart group falls back to the destination.
func businessScope(m *C.Metadata) string {
	if m.SmartBusiness != "" {
		return m.SmartBusiness
	}
	if m.ObservationHost != "" {
		return m.ObservationHost
	}
	if host := m.RuleHost(); host != "" {
		return host
	}
	return m.DstIP.String()
}

type deliveryKey struct {
	id, service string
	hop         bool
}
type deliveryState struct {
	smartDialSample
	lastFailure             time.Time
	request                 string
	quality                 serviceQuality
	history                 serviceHistory
	downloads               *downloadHealth
	bulkSuccess             time.Time
	reserveTrial, lastTrial time.Time
}

// Transport recovery must not erase independent delivery windows or trial budgets.
func (v *deliveryState) resetTransport(sample smartDialSample) {
	v.smartDialSample = sample
	v.lastFailure, v.request = time.Time{}, ""
}

// Keep only the last 32 classified outcomes. Silence and interrupted reads
// provide weaker evidence than a failed handshake and never implicate a hop.
type serviceQuality struct {
	burst                        *silentBurst
	interrupt                    interruptionHistory
	target                       string
	latestTarget, otherTarget    uint32
	severe, probationUntil       time.Time
	since, lastIssue, avoidUntil time.Time
	request                      string
	silent, interrupted, late    uint32
	samples                      int
}

// Keep recurrence separate from the short sample window. Only repeated
// multi-target episodes warrant restricted readmission.
type interruptionHistory struct {
	last, until, proof time.Time
	level              int
	request            string
}

func (r *interruptionHistory) avoid(now time.Time, multi bool) time.Duration {
	if !multi {
		return 45 * time.Second
	}
	if now.Sub(r.last) > 30*time.Minute {
		r.level = 0
	}
	if r.level < 3 {
		r.level++
	}
	r.last = now
	r.proof, r.request = time.Time{}, ""
	wait := 45 * time.Second << (r.level - 1)
	if r.level > 1 {
		r.until = now.Add(wait + 5*time.Minute)
	}
	return wait
}

// Retries share a request ID. A wave can briefly divert new dials but
// cannot escalate route or upstream health, or extend its own cooldown.
type silentBurst struct {
	start    time.Time
	requests [4]string
}

func (q *serviceQuality) burstAvoid(d *smartDelivery, now time.Time) bool {
	if d.Outcome != "no_response" || d.RequestID == "" {
		return false
	}
	if q.burst == nil || now.Sub(q.burst.start) >= 2*time.Second {
		q.burst = &silentBurst{start: now}
	}
	for i, id := range q.burst.requests {
		if id == d.RequestID {
			return false
		}
		if id == "" {
			q.burst.requests[i] = d.RequestID
			if i == len(q.burst.requests)-1 {
				q.burst = nil
				q.avoidUntil = now.Add(15 * time.Second)
				return true
			}
			break
		}
	}
	return false
}

func lateSmallReply(firstMS, down int64) bool { return firstMS >= 3000 && down < 256<<10 }

func (d *smartDelivery) lateReply() bool {
	return d.Network == "tcp" && d.Outcome == "response" && d.FirstResponseMS != nil && lateSmallReply(*d.FirstResponseMS, d.Downloaded)
}

func (q *serviceQuality) observe(d *smartDelivery, now time.Time) string {
	if d.lateObserved {
		return ""
	}
	if q.onProbation(now) && !d.started.Before(q.avoidUntil) && !d.started.Before(q.lastIssue) && d.stream == "" && d.Network == "tcp" &&
		d.Outcome == "response" && d.FirstResponseMS != nil && *d.FirstResponseMS+d.TCPDialMS < 1000 &&
		(d.RequestID == "" || d.RequestID != q.request) {
		r := &q.interrupt
		if now.Before(r.until) {
			if r.proof.IsZero() {
				r.proof, r.request = now, d.RequestID
				return ""
			}
			if d.started.Before(r.proof) || d.RequestID != "" && d.RequestID == r.request {
				return ""
			}
			*q = serviceQuality{since: now}
			return "interrupted_recovered"
		}
		*q = serviceQuality{since: now, interrupt: q.interrupt}
		return "late_recovered"
	}
	return q.record(d, now, d.stream == "" && d.lateReply())
}

func (q *serviceQuality) onProbation(now time.Time) bool {
	return !now.Before(q.avoidUntil) && (now.Before(q.probationUntil) || now.Before(q.interrupt.until))
}

func (q *serviceQuality) record(d *smartDelivery, now time.Time, late bool) string {
	if d.started.Before(q.avoidUntil) || now.Before(q.avoidUntil) {
		return ""
	}
	if now.Sub(q.since) >= 90*time.Second {
		// A pair of severe stalls may straddle a bucket boundary. Preserve
		// the independence guard and the bounded recovery deadline.
		*q = serviceQuality{since: now, interrupt: q.interrupt, severe: q.severe, lastIssue: q.lastIssue, request: q.request, avoidUntil: q.avoidUntil, probationUntil: q.probationUntil}
	}
	if q.burstAvoid(d, now) {
		return "silent_burst_avoid"
	}
	if d.started.Before(q.lastIssue) || d.RequestID != "" && q.request == d.RequestID {
		return ""
	}
	q.silent <<= 1
	q.interrupted <<= 1
	// Track the two most recent distinct targets in the same 32 samples.
	q.latestTarget <<= 1
	q.otherTarget <<= 1
	q.late <<= 1
	if q.samples < 32 {
		q.samples++
	}
	if d.Outcome == "response" && !late {
		return ""
	}
	q.lastIssue, q.request = now, d.RequestID
	q.interrupt.proof = time.Time{}
	action := ""
	switch {
	case late:
		// Count independent late first reads, never the head start of a different dial.
		q.late |= 1
		ms := d.first.Load() - 1
		if d.FirstResponseMS != nil {
			ms = *d.FirstResponseMS
		}
		pair := false
		if ms >= 5000 {
			pair = !q.severe.IsZero() && now.Sub(q.severe) <= 90*time.Second
			q.severe = now
		}
		if n := bits.OnesCount32(q.late); pair || n >= 3 && n*5 >= q.samples {
			action = "late_avoid"
		}
	case d.Outcome == "no_response":
		q.silent |= 1
		if bits.OnesCount32(q.silent) >= 3 {
			action = "silent_avoid"
		}
	case d.Outcome == "response_then_error":
		q.interrupted |= 1
		if d.TargetTag != "" {
			if q.target != d.TargetTag {
				q.otherTarget = q.latestTarget
				q.target = d.TargetTag
			}
			q.latestTarget = 1
		}
		if n := bits.OnesCount32(q.interrupted); n >= 5 && n*5 >= q.samples*2 {
			action = "interrupted_avoid"
		}
	}
	if action != "" {
		wait := 45 * time.Second
		if action == "interrupted_avoid" {
			wait = q.interrupt.avoid(now, q.otherTarget != 0)
		}
		*q = serviceQuality{avoidUntil: now.Add(wait), request: d.RequestID, interrupt: q.interrupt}
		if action == "late_avoid" {
			q.probationUntil = q.avoidUntil.Add(5 * time.Minute)
		}
	}
	return action
}

func (v deliveryState) trialInterval(now time.Time, hop bool) time.Duration {
	if !v.until.IsZero() || now.Before(v.quality.interrupt.until) {
		return 10 * time.Second
	}
	// Once a shared hop has recovered, do not throttle healthy siblings.
	if !hop && now.Sub(v.recovered) < 30*time.Second {
		return 2 * time.Second
	}
	return 0
}

func deliveryKeys(id, service, hop string) [3]deliveryKey {
	return [3]deliveryKey{{id, service, false}, {id, "", false}, {hop, "", true}}
}

func (h *smartDialHealth) initDeliveryLocked() {
	if h.delivery == nil {
		h.delivery = lru.New(lru.WithSize[deliveryKey, deliveryState](8192), lru.WithAge[deliveryKey, deliveryState](3600))
	}
}

// Keep two recent independent routes per service. A shared slowdown
// weakens the evidence for eviction, but never erases observed latency.
// Called under h.mu for both live and terminal first-read samples.
type latePath struct {
	id, hop, request string
	at               time.Time
}

func (h *smartDialHealth) recordLate(q *serviceQuality, d *smartDelivery, now time.Time) string {
	before := *q
	action := q.record(d, now, true)
	if action == "" && !q.lastIssue.After(before.lastIssue) {
		return ""
	}
	if h.latePaths == nil {
		h.latePaths = lru.New(lru.WithSize[string, [2]latePath](1024), lru.WithAge[string, [2]latePath](60))
	}
	paths, _ := h.latePaths.Get(d.business)
	latest := [2]latePath{{d.EndpointID, d.hop, d.RequestID, now}}
	for _, p := range paths {
		if p.id == "" || p.id == d.EndpointID || d.hop != "" && p.hop == d.hop || d.RequestID != "" && p.request == d.RequestID || now.Sub(p.at) > 30*time.Second {
			continue
		}
		latest[1] = p
		if action == "late_avoid" {
			// Keep prior independent evidence, suppress only this escalation.
			*q = before
			q.lastIssue, q.request = now, d.RequestID
			action = "late_shared"
		}
		break
	}
	h.latePaths.Set(d.business, latest)
	return action
}

// First read is observable long before a keep-alive connection closes.
// Update only the service window, never a terminal outcome or hop health.
func (h *smartDialHealth) observeLate(d *smartDelivery, now time.Time) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.initDeliveryLocked()
	k := deliveryKey{id: d.EndpointID, service: d.business}
	v, _ := h.delivery.Get(k)
	action := h.recordLate(&v.quality, d, now)
	h.delivery.Set(k, v)
	return action
}

// Update all scopes under one lock. Overlapping connections and retries of
// the same tunnel request cannot independently escalate a failing path.
func (h *smartDialHealth) deliveryResult(d *smartDelivery, now time.Time) string {
	failed := d.Outcome == "transport_error" || d.Outcome == "handshake_error"
	soft := d.Outcome == "no_response" || d.Outcome == "response_then_error"
	if d.EndpointID == "" || d.business == "" || (!failed && !soft && d.Outcome != "response") {
		return ""
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.initDeliveryLocked()
	action := ""
	// Only an explicit reset can count against a substantial transfer.
	// Other post-response errors remain diagnostic and cannot prove recovery.
	if d.Downloaded >= 256<<10 && (d.Outcome == "response" || d.Outcome == "response_then_error" && d.ErrorClass == "reset") {
		k := deliveryKey{id: d.EndpointID, service: d.business}
		v, _ := h.delivery.Get(k)
		if v.downloads == nil {
			v.downloads = &downloadHealth{}
		}
		action = v.downloads.observe(d, now)
		h.delivery.Set(k, v)
		routeKey := deliveryKey{id: d.EndpointID}
		route, _ := h.delivery.Get(routeKey)
		if d.Outcome == "response_then_error" {
			route.bulkSuccess = time.Time{}
			h.delivery.Set(routeKey, route)
		} else if d.Downloaded >= 8<<20 && (route.downloads == nil || !d.started.Before(route.downloads.until)) {
			route.bulkSuccess = now
			h.delivery.Set(routeKey, route)
		}
		if route.downloads != nil || downloadAvoided(action) {
			if route.downloads == nil {
				route.downloads = &downloadHealth{}
			}
			action = route.downloads.routeResult(d, action, now)
			h.delivery.Set(routeKey, route)
		}
	}
	if d.establishedTransfer() {
		return action
	}
	for i, k := range deliveryKeys(d.EndpointID, d.business, d.hop) {
		if k.id == "" {
			continue
		}
		v, ok := h.delivery.Get(k)
		if i == 0 {
			v.history.observe(d, now)
			if failed {
				h.delivery.Set(k, v)
			}
		}
		if i == 0 && !failed {
			var a string
			if !d.lateObserved && d.stream == "" && d.lateReply() {
				a = h.recordLate(&v.quality, d, now)
			} else {
				a = v.quality.observe(d, now)
			}
			if a != "" {
				action = a
			}
			h.delivery.Set(k, v)
			if soft || d.lateReply() {
				return action
			}
		}
		if !failed {
			if !ok || v.until.IsZero() || v.trial.IsZero() || d.started.Before(v.until) || !d.started.After(v.started) || d.RequestID != "" && v.request == d.RequestID {
				continue
			}
			v.started = d.started
			v.request = d.RequestID
			v.proofs++
			if v.proofs >= 2 {
				v.resetTransport(smartDialSample{started: d.started, level: v.level, recovered: now})
				action = "recovered"
			}
			h.delivery.Set(k, v)
			continue
		}
		if d.started.Before(v.lastFailure) || d.started.Before(v.until) || !d.started.After(v.started) || d.RequestID != "" && v.request == d.RequestID {
			continue
		}
		if !v.recovered.IsZero() && now.Sub(v.recovered) > 30*time.Minute {
			v.resetTransport(smartDialSample{})
		}
		witness := d.business
		if k.hop {
			witness = d.EndpointID
		}
		repeat := !v.lastFailure.IsZero() && now.Sub(v.lastFailure) <= 30*time.Second && (i == 0 || v.node != witness)
		v.started, v.lastFailure, v.request, v.node = d.started, now, d.RequestID, witness
		if repeat || !v.until.IsZero() {
			v.cool(now)
			action = [3]string{"service_cooldown", "route_cooldown", "hop_cooldown"}[i]
		} else if i == 0 {
			action = "service_avoid"
		}
		h.delivery.Set(k, v)
	}
	return action
}

// Keep the last usable path if every live exit is impaired. Never consult
// these records for probes, UDP, or a manual pin.
func (s *Smart) deliveryCandidates(m *C.Metadata, all, pool []C.Proxy, now time.Time) []C.Proxy {
	if m.Type == C.INNER || m.NetWork != C.TCP || s.selected.Load() != "" || len(pool) == 0 {
		return pool
	}
	h := s.businessHealth()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.delivery == nil {
		return pool
	}
	ids := s.routes(all).ids
	service := businessScope(m)
	purpose := smartRequestPurpose(m)
	bulk := purpose == "media" || purpose == "download" || streamScope(m) != ""
	var ready []C.Proxy
	live := false
	for i, p := range pool {
		keys := deliveryKeys(ids[p.Name()], service, smartHop(p))
		blocked := false
		var trials [3]deliveryState
		var downloadTrial [2]*downloadHealth
		knownBulk := bulk
		for j, k := range keys {
			if k.id == "" {
				continue
			}
			v, ok := h.delivery.Get(k)
			if !ok {
				continue
			}
			if j == 0 && v.downloads != nil {
				knownBulk = true
			}
			if j < 2 && knownBulk && v.downloads.probation(now) {
				if now.Before(v.downloads.until) || now.Sub(v.downloads.trial) < downloadTrialInterval {
					blocked = true
					break
				}
				downloadTrial[j] = v.downloads
			}
			interval := v.trialInterval(now, k.hop)
			avoid := j == 0 && (now.Before(v.quality.avoidUntil) || v.until.IsZero() && now.Sub(v.lastFailure) < 10*time.Second)
			if now.Before(v.until) || avoid || interval > 0 && now.Sub(v.trial) < interval {
				blocked = true
				break
			}
			if interval > 0 {
				trials[j] = v
			}
		}
		if blocked {
			if ready == nil {
				ready = make([]C.Proxy, i, len(pool))
				copy(ready, pool[:i])
			}
			continue
		}
		for _, q := range downloadTrial {
			if q != nil && p.AliveForTestUrl(s.testUrl) {
				q.trial = now
			}
		}
		if !live && p.AliveForTestUrl(s.testUrl) {
			live = true
		}
		if ready != nil {
			ready = append(ready, p)
		}
		for j, v := range trials {
			if v.trialInterval(now, keys[j].hop) > 0 {
				v.trial = now
				h.delivery.Set(keys[j], v)
			}
		}
	}
	if ready == nil {
		return pool
	}
	if !live && (s.fallback == nil || !s.fallback.noEligible) {
		return pool
	}
	return ready
}

// Bound the damage a single silent destination can do to otherwise working
// routes. Evidence expires from the first miss, even during a continuous flood.
type targetWitness struct{ endpoint, path, request string }

type targetFailures struct {
	since, last time.Time
	witnesses   [3]targetWitness
	recent      [4]struct {
		endpoint string
		ended    time.Time
	}
}

func (h *smartDialHealth) targetSilence(d *smartDelivery, m *C.Metadata, now time.Time) string {
	k := deliveryKey{id: deliveryTarget(m), service: d.business}
	if d.Outcome == "no_response" {
		d.TargetEvidence = "missing_identity"
	}
	if k.id == "" || d.Outcome == "no_response" && d.RequestID == "" {
		return ""
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.targets == nil && d.Outcome == "response" {
		return ""
	}
	if h.targets == nil {
		h.targets = lru.New(lru.WithSize[deliveryKey, targetFailures](1024), lru.WithAge[deliveryKey, targetFailures](600))
	}
	v, ok := h.targets.Get(k)
	if d.Outcome == "response" {
		if ok && !d.started.Before(v.last) {
			h.targets.Delete(k)
		}
		return ""
	}
	if !ok || now.Sub(v.since) >= 10*time.Minute {
		v = targetFailures{since: now}
	}
	if v.witnesses[len(v.witnesses)-1].endpoint != "" {
		d.TargetEvidence = "confirmed"
		return "target_silence"
	}
	// Coalesce overlapping misses before burst detection and calibration,
	// even for a cold endpoint. Duplicates never extend the episode.
	if !d.started.IsZero() && d.EndpointID != "" {
		slot := 0
		for i, miss := range v.recent {
			if miss.endpoint == d.EndpointID {
				if d.started.Before(miss.ended) {
					d.TargetEvidence = "overlap"
					return "target_overlap"
				}
				slot = i
				break
			}
			if miss.ended.Before(v.recent[slot].ended) {
				slot = i
			}
		}
		v.recent[slot].endpoint, v.recent[slot].ended = d.EndpointID, now
		v.last = now
		h.targets.Set(k, v)
	}
	d.TargetEvidence = "insufficient_replies"
	if h.delivery == nil {
		return ""
	}
	state, known := h.delivery.Get(deliveryKey{id: d.EndpointID, service: d.business})
	if !known || state.history.estimate(now).replies < 3 {
		return ""
	}
	path := d.hop
	if path == "" {
		path = d.Node
	}
	for i, w := range v.witnesses {
		switch {
		case w.request == d.RequestID:
			d.TargetEvidence = "repeat_request"
			return ""
		case w.endpoint == d.EndpointID:
			d.TargetEvidence = "repeat_endpoint"
			return ""
		case path != "" && w.path == path:
			d.TargetEvidence = "shared_path"
			return ""
		}
		if w.endpoint == "" {
			if i == 0 {
				v.since = now
			}
			d.TargetEvidence = [...]string{"first", "second", "confirmed"}[i]
			v.witnesses[i] = targetWitness{d.EndpointID, path, d.RequestID}
			v.last = now
			h.targets.Set(k, v)
			if i == len(v.witnesses)-1 {
				return "target_silence"
			}
			return ""
		}
	}
	return ""
}
