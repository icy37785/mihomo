package outboundgroup

import (
	"context"
	"sort"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
)

type adaptivePool struct {
	size int
	*routeEvidence
}

// Linked groups share only path evidence, never membership or winner caches.
type routeEvidence struct {
	health    smartDialHealth
	incidents *lru.LruCache[incidentKey, incident]
	quality   *lru.LruCache[qualityKey, smartResults]
	budgets   *lru.LruCache[sampleKey, sourceBudget]
	samples   *lru.LruCache[sampleKey, time.Time]
}
type qualityKey struct{ endpoint, service, network, purpose string }
type sourceBudget struct {
	start time.Time
	used  int
}
type sampleKey struct{ source, host, network, stream string }

func newAdaptivePool(size int) *adaptivePool {
	return &adaptivePool{size: size, routeEvidence: &routeEvidence{
		health:    smartDialHealth{progressive: true},
		incidents: lru.New(lru.WithSize[incidentKey, incident](4096), lru.WithAge[incidentKey, incident](180)),
		quality:   lru.New(lru.WithSize[qualityKey, smartResults](4096), lru.WithAge[qualityKey, smartResults](1800)),
		budgets:   lru.New(lru.WithSize[sampleKey, sourceBudget](4096), lru.WithAge[sampleKey, sourceBudget](30)),
		samples:   lru.New(lru.WithSize[sampleKey, time.Time](8192), lru.WithAge[sampleKey, time.Time](30))}}
}

// Use a fixed window from the last admitted sample. Dropped polls must not
// extend it indefinitely. Routing and raw observations are never throttled.
func (a *adaptivePool) admit(m *C.Metadata, stream string, now time.Time) bool {
	return a.admitRoute(m, stream, "", now)
}
func (a *adaptivePool) admitRoute(m *C.Metadata, stream, endpoint string, now time.Time) bool {
	host, source, _ := smartexternal.TrafficScope(m)
	if stream == "delivery_failure" && host != "" {
		host += "\x00" + endpoint
	}
	if host == "" || source == "" {
		return true
	}
	purpose := smartRequestPurpose(m)
	accepted := false
	a.samples.Compute(sampleKey{source, host, m.NetWork.String(), stream}, func(last time.Time, ok bool) (time.Time, bool) {
		if ok && now.Sub(last) < 30*time.Second {
			return last, false
		}
		a.budgets.Compute(sampleKey{source, purpose, m.NetWork.String(), stream}, func(b sourceBudget, ok bool) (sourceBudget, bool) {
			if !ok || now.Sub(b.start) >= 30*time.Second {
				b = sourceBudget{start: now}
			}
			if b.used < 6 {
				accepted = true
				b.used++
			}
			return b, false
		})
		if !accepted {
			return last, !ok
		}
		return now, false
	})
	return accepted
}

func (a *adaptivePool) record(d *smartDelivery) {
	if d.EndpointID == "" || !d.evaluable() {
		return
	}
	k := qualityKey{d.EndpointID, d.service, d.Network, d.Purpose}
	a.observe(k, d)
	if k.service != "" {
		k.service = ""
		a.observe(k, d)
	}
}

func (a *adaptivePool) observe(k qualityKey, d *smartDelivery) {
	a.quality.Compute(k, func(r smartResults, _ bool) (smartResults, bool) {
		if r.count() >= 32 {
			r.Responses /= 2
			r.Errors /= 2
			r.Interrupted /= 2
			r.Silent /= 2
			r.Transfers /= 2
		}
		r.observe(d)
		return r, false
	})
}

func (r smartResults) reserveOnly() bool {
	return r.Responses >= 5 && r.LatencyMS >= 1200 || r.count() >= 8 && r.failureCost() >= 0.2
}

func routeCost(p C.Proxy, url, purpose string, r smartResults) float64 {
	delay := p.LastDelayForTestUrl(url)
	cost := float64(delay)
	if delay == 0 || delay == 65535 {
		cost = 900
	}
	if history, ok := p.(interface{ SmartProbeHistory(string) []C.DelayHistory }); ok {
		samples := history.SmartProbeHistory(url)
		if len(samples) > 5 {
			samples = samples[len(samples)-5:]
		}
		for _, sample := range samples {
			if sample.Delay == 0 || sample.Delay >= 5000 {
				cost += 350
			}
		}
	}
	if r.Responses >= 3 {
		cost = .25*cost + .75*r.LatencyMS
		if (purpose == "download" || purpose == "media") && r.Transfers >= 3 {
			cost *= 1 + 512*1024/(512*1024+r.Rate)
		}
	}
	if n := r.count(); n > 0 {
		cost += 3000 * r.failureCost() * float64(n) / float64(n+2)
	}
	return cost
}

func (s *Smart) adaptiveCandidates(ctx context.Context, m *C.Metadata, all, pool []C.Proxy, dialTCP bool) []C.Proxy {
	a := s.adaptive
	snap := s.routes(all)

	purpose := smartRequestPurpose(m)
	m.SmartRouteScope = snap.generation() + "-" + purpose
	m.SmartService = m.SmartTarget
	if m.SmartService == "" {
		m.SmartService = m.RuleHost()
	}
	if len(pool) == 0 || s.selected.Load() != "" {
		return pool
	}
	type candidate struct {
		p       C.Proxy
		cost    float64
		hop     string
		reserve bool
		proven  bool
	}
	handoff := s.isBackup(ctx)
	ranked := make([]candidate, 0, len(pool))
	now := time.Now()
	for _, p := range pool {
		k := qualityKey{snap.ids[p.Name()], m.SmartService, m.NetWork.String(), purpose}
		r, _ := a.quality.Get(k)
		cost := routeCost(p, s.testUrl, purpose, r)
		proven := r.Responses >= 3 && r.failureCost() < 0.2
		reserve := r.reserveOnly()
		// Never transfer a single site's ranking to a different service. Only
		// use sustained poor results as a guardrail during a cold start.
		if k.service != "" && r.count() < 3 {
			k.service = ""
			broad, _ := a.quality.Get(k)
			reserve = reserve || broad.count() >= 8 && broad.reserveOnly()
			if handoff && broad.Responses >= 8 && broad.failureCost() < 0.1 && r.count() == 0 {
				proven = true
			}
		}
		hop := smartHop(p)
		if a.impaired(k.endpoint, hop, k.network, now) || s.sharedFailedHop(ctx, p) || m.NetWork == C.TCP && s.businessHealth().delayedID(all, k.endpoint, hop, now) {
			reserve = true
			cost += 10000
		}
		ranked = append(ranked, candidate{p, cost, hop, reserve, proven})
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].reserve != ranked[j].reserve {
			return !ranked[i].reserve
		}
		if handoff && ranked[i].proven != ranked[j].proven {
			return ranked[i].proven
		}
		return ranked[i].cost < ranked[j].cost
	})
	seen := make(map[string]bool)
	paths := make(map[string]bool, len(pool))
	var primary, shared, spare []C.Proxy
	for _, v := range ranked {
		id := snap.ids[v.p.Name()]
		if paths[id] {
			continue
		}
		paths[id] = true
		if v.reserve || dialTCP && !s.businessHealth().admitTrial(all, id, now) {
			spare = append(spare, v.p)
			continue
		}
		if v.hop != "" && seen[v.hop] {
			shared = append(shared, v.p)
			continue
		}
		seen[v.hop] = true
		primary = append(primary, v.p)
		if len(primary) == a.size {
			return primary
		}
	}
	primary = append(primary, shared...)
	// Keep marginal paths reachable on handoff or when no alternative exists.
	if len(primary) == 0 && (handoff || (!dialTCP && m.NetWork == C.TCP || s.fallback == nil || !s.fallback.noEligible)) {
		primary = append(primary, spare...)
	}
	if len(primary) > a.size {
		primary = primary[:a.size]
	}
	return primary
}

// Require two distinct failing paths before implicating a shared hop.
// A successful probe or TCP open is not evidence of business recovery.
type incidentKey struct {
	network, key string
	hop          bool
}
type incident struct {
	first, until time.Time
	endpoint     string
	failures     int
}

func (a *adaptivePool) noteIncident(d *smartDelivery, now time.Time) {
	if d.EndpointID == "" || (d.Outcome != "transport_error" && d.Outcome != "handshake_error" && d.Outcome != "no_response" && d.Outcome != "degraded") {
		return
	}
	for _, k := range []incidentKey{{d.Network, d.EndpointID, false}, {d.Network, d.hop, true}} {
		if k.key == "" {
			continue
		}
		a.incidents.Compute(k, func(v incident, ok bool) (incident, bool) {
			if now.Before(v.until) {
				return v, false
			}
			if !ok || now.Sub(v.first) >= time.Minute {
				v = incident{first: now, endpoint: d.EndpointID}
			}
			v.failures++
			if k.hop && v.endpoint != d.EndpointID || !k.hop && v.failures >= 2 {
				v.until = now.Add(time.Minute)
			}
			return v, false
		})
	}
}

func (a *adaptivePool) impaired(id, hop, network string, now time.Time) bool {
	for _, k := range []incidentKey{{network, id, false}, {network, hop, true}} {
		if k.key != "" {
			if v, ok := a.incidents.Get(k); ok && now.Before(v.until) {
				return true
			}
		}
	}
	return false
}
