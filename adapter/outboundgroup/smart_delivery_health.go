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
	lastFailure time.Time
	request     string
	quality     serviceQuality
	history     serviceHistory
	downloads   *downloadHealth
	bulkSuccess time.Time
}

// Keep only the last 32 classified outcomes. Silence and interrupted reads
// provide weaker evidence than a failed handshake and never implicate a hop.
type serviceQuality struct {
	burst                        *silentBurst
	since, lastIssue, avoidUntil time.Time
	request                      string
	silent, interrupted          uint32
	samples                      int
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

func (q *serviceQuality) observe(d *smartDelivery, now time.Time) string {
	if d.started.Before(q.avoidUntil) || now.Before(q.avoidUntil) {
		return ""
	}
	if now.Sub(q.since) >= 90*time.Second {
		*q = serviceQuality{since: now}
	}
	if q.burstAvoid(d, now) {
		return "silent_burst_avoid"
	}
	if d.started.Before(q.lastIssue) || d.RequestID != "" && q.request == d.RequestID {
		return ""
	}
	q.silent <<= 1
	q.interrupted <<= 1
	if q.samples < 32 {
		q.samples++
	}
	if d.Outcome == "response" {
		return ""
	}
	q.lastIssue, q.request = now, d.RequestID
	action := ""
	switch d.Outcome {
	case "no_response":
		q.silent |= 1
		if bits.OnesCount32(q.silent) >= 3 {
			action = "silent_avoid"
		}
	case "response_then_error":
		q.interrupted |= 1
		if n := bits.OnesCount32(q.interrupted); n >= 5 && n*5 >= q.samples*2 {
			action = "interrupted_avoid"
		}
	}
	if action != "" {
		*q = serviceQuality{avoidUntil: now.Add(45 * time.Second), request: d.RequestID}
	}
	return action
}

func (v deliveryState) trialInterval(now time.Time, hop bool) time.Duration {
	if !v.until.IsZero() {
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
	if h.delivery == nil {
		h.delivery = lru.New(lru.WithSize[deliveryKey, deliveryState](8192), lru.WithAge[deliveryKey, deliveryState](3600))
	}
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
			if a := v.quality.observe(d, now); a != "" {
				action = a
			}
			h.delivery.Set(k, v)
			if soft {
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
				v = deliveryState{downloads: v.downloads, history: v.history, smartDialSample: smartDialSample{started: d.started, level: v.level, recovered: now}}
				action = "recovered"
			}
			h.delivery.Set(k, v)
			continue
		}
		if d.started.Before(v.lastFailure) || d.started.Before(v.until) || !d.started.After(v.started) || d.RequestID != "" && v.request == d.RequestID {
			continue
		}
		if !v.recovered.IsZero() && now.Sub(v.recovered) > 30*time.Minute {
			v = deliveryState{downloads: v.downloads, history: v.history}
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
}

func (h *smartDialHealth) targetSilence(d *smartDelivery, m *C.Metadata, now time.Time) bool {
	k := deliveryKey{id: deliveryTarget(m), service: d.business}
	if d.Outcome == "no_response" {
		d.TargetEvidence = "missing_identity"
	}
	if k.id == "" || d.Outcome == "no_response" && d.RequestID == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.targets == nil && d.Outcome == "response" {
		return false
	}
	if h.targets == nil {
		h.targets = lru.New(lru.WithSize[deliveryKey, targetFailures](1024), lru.WithAge[deliveryKey, targetFailures](600))
	}
	v, ok := h.targets.Get(k)
	if d.Outcome == "response" {
		if ok && !d.started.Before(v.last) {
			h.targets.Delete(k)
		}
		return false
	}
	if !ok || now.Sub(v.since) >= 10*time.Minute {
		v = targetFailures{since: now}
	}
	if v.witnesses[len(v.witnesses)-1].endpoint != "" {
		d.TargetEvidence = "confirmed"
		return true
	}
	d.TargetEvidence = "insufficient_replies"
	if h.delivery == nil {
		return false
	}
	state, known := h.delivery.Get(deliveryKey{id: d.EndpointID, service: d.business})
	if !known || state.history.estimate(now).replies < 3 {
		return false
	}
	path := d.hop
	if path == "" {
		path = d.Node
	}
	for i, w := range v.witnesses {
		switch {
		case w.request == d.RequestID:
			d.TargetEvidence = "repeat_request"
			return false
		case w.endpoint == d.EndpointID:
			d.TargetEvidence = "repeat_endpoint"
			return false
		case path != "" && w.path == path:
			d.TargetEvidence = "shared_path"
			return false
		}
		if w.endpoint == "" {
			d.TargetEvidence = [...]string{"first", "second", "confirmed"}[i]
			v.witnesses[i] = targetWitness{d.EndpointID, path, d.RequestID}
			v.last = now
			h.targets.Set(k, v)
			return i == len(v.witnesses)-1
		}
	}
	return false
}
