package outboundgroup

import (
	"context"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type streamKey struct {
	scope, id string
	network   C.NetWork
}

func (s *Smart) streams() *lru.LruCache[streamKey, streamStatus] {
	s.streamOnce.Do(func() {
		s.streamCache = lru.New(lru.WithSize[streamKey, streamStatus](2048), lru.WithAge[streamKey, streamStatus](int64(streamSlowHintAge/time.Second)))
		s.restoreMedia(time.Now())
	})
	return s.streamCache
}

type streamSample struct {
	firstUpload, waitingSince    time.Time
	waitBytes                    int64
	waiting, weak                bool
	slow, fast, low, limited     int
	constrained                  bool
	penalized, announced, silent bool
}

// Traffic counters cannot distinguish a request from a keepalive. Report
// a gap once per episode, without changing the route or closing the flow.
func (q *streamSample) gap(now time.Time, upDelta, downDelta int64) string {
	if downDelta > 0 {
		q.waitingSince, q.waitBytes = time.Time{}, 0
		if q.waiting {
			q.waiting = false
			return "media_resumed"
		}
	} else if !q.waiting {
		q.waitBytes += upDelta
		if q.waitBytes >= 1200 && q.waitingSince.IsZero() {
			q.waitingSince = now
		}
		if !q.waitingSince.IsZero() && now.Sub(q.waitingSince) >= 5*time.Second {
			q.waiting = true
			return "media_wait"
		}
	}
	return ""
}

func consecutiveWindows(previous int, matches bool) int {
	if matches {
		return previous + 1
	}
	return 0
}

func (q *streamSample) observe(udp bool, now time.Time, up, down int64, rate float64, idle bool, drops int) string {
	if q.silent {
		return ""
	}
	if udp && up > 0 && down == 0 {
		if q.firstUpload.IsZero() {
			q.firstUpload = now
		}
		if up >= 2400 && now.Sub(q.firstUpload) >= 2*time.Second {
			q.silent = true
			return "media_udp_silent"
		}
	}
	if idle {
		q.slow, q.fast, q.low, q.limited = 0, 0, 0, 0
		return ""
	}
	if rate <= 0 {
		return ""
	}
	q.slow = consecutiveWindows(q.slow, rate < streamSlowRate)
	q.low = consecutiveWindows(q.low, rate < streamLowRate)
	// Leave a dead band below fast admission so small rate fluctuations
	// cannot repeatedly revoke a healthy stream's preference.
	q.limited = consecutiveWindows(q.limited, rate < streamFastRate*7/8)
	q.fast = consecutiveWindows(q.fast, rate >= streamFastRate)
	// Buffered playback can pause after a burst. Require a sustained drop
	// before moving new requests away from an established fast transfer.
	limit := 3
	if q.announced && down >= 8<<20 {
		limit = 8
	}
	// Count only uninterrupted, download-dominated windows. The shared
	// quality sampler resets slowWindows on idle or a return to baseline.
	windows := 6
	if drops >= 4 {
		windows = 4
	}
	severe := q.slow >= limit && down >= 128<<10
	low := q.low >= windows && down >= 2<<20 && q.slow == 0
	if !q.penalized && (severe || low) {
		q.penalized = true
		return "media_slow"
	}
	if !q.penalized && !q.constrained && q.limited >= windows && down >= 2<<20 && q.low == 0 {
		q.constrained = true
		return "media_limited"
	}
	recovery := 2
	if q.constrained && !q.penalized {
		recovery = 3
	}
	if q.fast == recovery && (q.penalized || q.constrained) {
		q.constrained = false
		q.penalized = false
		q.announced = true
		return "media_recovered"
	}
	if q.fast == 2 && !q.announced && !q.constrained {
		q.announced = true
		return "media_fast"
	}
	return ""
}

// A first datagram ends the trial, but cannot erase prior weak evidence.
// mediaHost is immutable across socket callbacks and tracker updates.
func (s *Smart) liveMediaReply(d *smartDelivery, now time.Time) {
	if d == nil || d.mediaHost == "" || d.EndpointID == "" || d.mixed.Load() || s.ctx.Err() != nil || s.selected.Load() != "" || d.ConfigurationID != smartexternal.Default.Identity().ConfigurationID {
		return
	}
	if d.stream == "" {
		return
	}
	s.streams().Compute(streamKey{d.stream, d.EndpointID, C.UDP}, func(v streamStatus, found bool) (streamStatus, bool) {
		if v.lastMiss.IsZero() || now.Sub(v.lastMiss) >= 90*time.Second {
			v.mediaReply(d.started, now)
		} else {
			// Keep recent weak evidence until this connection has enough
			// sustained data to prove recovery.
			v.pendingUntil = time.Time{}
		}
		return v, !found
	})
}

// Called under the observer lock. A change only affects subsequent flows.
func (o *smartDownloadObserver) observeStream(info *statistic.TrackerInfo, now time.Time, up, down int64, rate float64) {
	d := o.delivery
	if d == nil || d.mixed.Load() || o.group.ctx.Err() != nil || o.group.selected.Load() != "" || d.ConfigurationID != smartexternal.Default.Identity().ConfigurationID {
		return
	}
	if d.stream == "" {
		return
	}
	if down >= 1<<20 && statistic.SmartTrafficObservationEnabled() {
		if event := o.stream.gap(now, up-o.upload, down-o.download); event != "" {
			logSmartDecision(map[string]any{"event": event, "flow_id": d.FlowID, "network": d.Network, "node": d.Node, "group": o.group.Name(), "downloaded_bytes": down, "uploaded_bytes": up})
		}
	}
	action := o.stream.observe(d.Network == "udp", now, up, down, rate, o.quality.start.IsZero(), o.quality.slowWindows)
	if action == "" && !o.stream.weak && d.Network == "udp" && weakPayload(up, down, now.Sub(info.Start)) && now.Sub(info.Start) >= 10*time.Second && up > o.upload {
		o.stream.weak = true
		action = "weak"
	}
	if d.Network == "tcp" && o.download == 0 && down > 0 && lateSmallReply(d.first.Load()-1, down) {
		action = "media_late"
		o.stream.penalized = true
	}
	if action == "" {
		return
	}
	key := streamKey{d.stream, d.EndpointID, info.Metadata.NetWork}
	s := o.group
	invalidated := false
	accepted := false
	var sample smart.MediaSample
	s.streams().Compute(key, func(v streamStatus, _ bool) (streamStatus, bool) {
		previous := v.hint
		if action == "weak" {
			action = v.missAction(d, now, "media_udp_weak_")
			accepted = action != ""
			if action == "media_udp_weak_avoid" {
				v.hint = smart.MediaSample{At: now.UnixMilli()}
			}
		} else {
			accepted = v.live(action, d, now)
		}
		sample = v.hint
		if action == "media_recovered" {
			sample = previous
		}
		return v, false
	})
	if !accepted {
		return
	}
	invalidate := action == "media_udp_silent" || action == "media_slow" || action == "media_late" || action == "media_udp_weak_avoid"
	if action == "media_limited" || invalidate {
		s.saveMedia(key, d.started, sample)
	} else if action == "media_recovered" && sample.At > 0 {
		s.saveMedia(key, time.UnixMilli(sample.At), smart.MediaSample{})
	}
	if invalidate && len(d.winner) > 0 {
		invalidated = s.store.InvalidateUnwrapResult(s.Name(), s.configName, d.cacheKey, d.winner)
	}
	if statistic.SmartTrafficObservationEnabled() {
		logSmartDecision(map[string]any{"event": "smart_media_health", "flow_id": d.FlowID, "network": d.Network, "node": d.Node, "group": s.Name(), "health_action": action, "media_domain": d.stream, "downloaded_bytes": down, "uploaded_bytes": up, "download_bytes_per_second": rate, "cache_invalidated": invalidated})
	}
}

func (s *Smart) streamCandidates(m *C.Metadata, all, pool []C.Proxy, now time.Time) []C.Proxy {
	scope := streamScope(m)
	if scope == "" && m.NetWork == C.UDP && m.Type != C.INNER && s.adaptive == nil {
		scope = "udp:" + businessScope(m)
	}
	if scope == "" || s.selected.Load() != "" || len(pool) < 2 {
		return pool
	}
	ids := s.routes(all).ids
	var kept []C.Proxy
	var deferred map[string]bool
	for i, p := range pool {
		key := streamKey{scope, ids[p.Name()], m.NetWork}
		v, _ := s.streams().Get(key)
		if v.avoided(now) || m.NetWork == C.UDP && now.Before(v.pendingUntil) && v.score(now) == 0 ||
			v.silence.restricted(now) && !s.admitUDPTrial(key, now) {
			if kept == nil {
				kept = make([]C.Proxy, i, len(pool))
				copy(kept, pool[:i])
			}
			continue
		}
		if kept != nil {
			kept = append(kept, p)
		}
		if m.NetWork == C.TCP && m.SmartAttempt <= 1 && s.adaptive == nil && len(s.policyPriority) == 0 && v.deferRace(now) {
			if deferred == nil {
				deferred = make(map[string]bool)
			}
			deferred[p.Name()] = true
		}
	}
	if kept == nil {
		kept = pool
	} else if len(kept) == 0 || len(s.eligibleMembers(m, kept, m.NetWork == C.UDP)) == 0 {
		return pool
	}
	// Filter before selecting a winner so eager and lazy races share one pool.
	// Never sacrifice the last distinct backup or a tunnel retry.
	if len(deferred) > 0 {
		ready := (deliveryPlan{deferred: deferred}).candidates(kept)
		first := ""
		for _, p := range s.eligibleMembers(m, s.downloadCandidates(m, ready), false) {
			if s.businessHealth().delayed(all, p, now) {
				continue
			}
			id := ids[p.Name()]
			if first != "" && id != first {
				return ready
			}
			first = id
		}
	}
	return kept
}

// Only a confirmed recent slowdown can carry probation across restart.
// Older or ambiguous hints still rank backups but cannot empty a race.
func (v streamStatus) deferRace(now time.Time) bool {
	if score := v.score(now); score != 0 {
		return score < 0
	}
	age := now.Sub(time.UnixMilli(v.hint.At))
	return v.hint.Slow && age >= 0 && age < streamIssueWindow/2
}

// A restored hint affects both first choice and race admission, but
// cannot grant a transport timeout, a head start or a hard cooldown.
func (v streamStatus) rank(now time.Time) float64 {
	score := v.score(now)
	if score == 0 && v.hint.At > 0 {
		age := now.Sub(time.UnixMilli(v.hint.At))
		ttl := mediaHintAge(v.hint)
		if age >= 0 && age < ttl {
			if v.hint.Rate == 0 {
				return -.1 * (1 - float64(age)/float64(ttl))
			}
			return .4 * (1 - float64(age)/float64(ttl))
		}
	}
	return score
}

// Borrow a recent completed UDP transfer only for ordering a TCP trial.
// Dial deadlines, rewards and failure history remain transport-specific.
func (s *Smart) streamRank(key streamKey, now time.Time) (score float64, borrowed bool) {
	v, _ := s.streams().Get(key)
	score = v.rank(now)
	if key.network == C.TCP && score >= 0 {
		if rank := v.segmentRank(now); rank > score {
			return rank, false
		}
	}
	if score == 0 && key.network == C.TCP && s.canBorrowCapacity(key, v, C.UDP, now) {
		return .5, true
	}
	return
}

// Only break cold-start ties. A different transport cannot repair a
// negative observation or provide a native dial budget.
func (s *Smart) canBorrowCapacity(key streamKey, v streamStatus, from C.NetWork, now time.Time) bool {
	if now.Sub(v.lastSlow) < 15*time.Minute || now.Sub(v.lastIssue) < streamMemory {
		return false
	}
	for _, p := range v.recent {
		if now.Sub(p.at) < streamMemory {
			return false
		}
	}
	key.network = from
	u, ok := s.streams().Get(key)
	if !ok || u.score(now) <= 1 {
		return false
	}
	for _, p := range u.recent {
		if !p.short && p.bytes >= 8<<20 && p.rate >= streamFastRate && p.at.After(u.lastIssue) && p.at.After(u.lastSlow) && now.Sub(p.at) < 10*time.Minute {
			return true
		}
	}
	return false
}

// A measured video path can replace an unproven winner within its priority
// tier. Keep the original candidates available if it stalls.
func (s *Smart) preferStream(m *C.Metadata, pool, selected []C.Proxy, pinned bool) ([]C.Proxy, bool) {
	return s.preferStreamAudited(m, pool, selected, pinned, nil)
}
func (s *Smart) preferStreamAudited(m *C.Metadata, pool, selected []C.Proxy, pinned bool, audit *streamAudit) ([]C.Proxy, bool) {
	scope := streamScope(m)
	if scope == "" || len(selected) == 0 || len(pool) < 2 || s.selected.Load() != "" || s.adaptive != nil {
		return selected, false
	}
	now := time.Now()
	all := s.GetProxies(false)
	ids := s.routes(all).ids
	score := func(p C.Proxy) float64 {
		value, _ := s.streamRank(streamKey{scope, ids[p.Name()], m.NetWork}, now)
		return value
	}
	native := score(selected[0])
	best := native
	// Weak history alone cannot replace the native path with an untested
	// subscription entry. Require evidence of a better alternative.
	if native < 0 {
		v, _ := s.streams().Get(streamKey{scope, ids[selected[0].Name()], m.NetWork})
		if !v.deferRace(now) && !v.hint.Slow {
			best = 0
		}
	}
	var winner C.Proxy
	tier := s.getPriorityFactor(selected[0].Name())
	var eligible map[string]C.Proxy
	var reasons map[string]string
	if audit != nil {
		reasons = make(map[string]string)
	}
	// Resolve ties in native rank order, including when the cached exit failed.
	candidates := pool
	if native < 0 && len(selected) > 1 {
		candidates = append(selected[:len(selected):len(selected)], pool...)
	}
	for _, p := range candidates {
		value := score(p)
		name := p.Name()
		reason := ""
		switch {
		// -1 is a hard failure. Soft penalties can outrank a worse
		// native pick when no neutral or proven path is available.
		case value <= -1:
			reason = "recent_failure"
		case value <= best:
			reason = "lower_or_equal_score"
		case s.getPriorityFactor(name) != tier:
			reason = "priority"
		case s.businessHealth().delayed(all, p, now):
			reason = "dial_cooldown"
		default:
			if eligible == nil {
				eligible = s.eligibleWithReasons(m, s.downloadCandidates(m, pool), m.NetWork == C.UDP, nil, reasons)
			}
			if eligible[name] == nil {
				reason = reasons[name]
				if reason == "" {
					reason = "download_cooldown"
				}
			} else {
				winner, best = p, value
				reason = "outranked"
			}
		}
		if audit != nil {
			audit.reasons[name] = reason
		}
	}
	if winner == nil {
		return selected, false
	}
	// Occasionally keep an uncached, healthy native pick. Do not disturb
	// a reusable cache, or turn a recently failing path into a trial.
	if !pinned && native == 0 && best > 1 {
		explore := false
		s.streams().Compute(streamKey{scope, ids[winner.Name()], m.NetWork}, func(v streamStatus, found bool) (streamStatus, bool) {
			if !found || v.score(now) <= native {
				explore = true
				return v, !found
			}
			v.promotions = (v.promotions + 1) % 10
			explore = v.promotions == 0
			return v, false
		})
		if explore {
			if audit != nil {
				audit.reasons[winner.Name()] = "exploration"
			}
			return selected, false
		}
	}
	if audit != nil {
		audit.reasons[winner.Name()] = "reordered_after_media"
	}
	return preferProxy(selected, winner), true
}

func preferProxy(selected []C.Proxy, winner C.Proxy) []C.Proxy {
	ranked := []C.Proxy{winner}
	for _, candidate := range selected {
		if candidate.Name() != winner.Name() && len(ranked) < maxSelected {
			ranked = append(ranked, candidate)
		}
	}
	return ranked
}

func (s *Smart) mediaTCPWait(ctx context.Context, m *C.Metadata, p C.Proxy, audit map[string]int) time.Duration {
	scope := streamScope(m)
	if scope == "" || m.NetWork != C.TCP || s.selected.Load() != "" || s.adaptive != nil || s.isBackup(ctx) {
		return 0
	}
	v, ok := s.streams().Get(streamKey{scope, routeID(p), C.TCP})
	now := time.Now()
	score := v.score(now)
	if audit != nil {
		if segment := v.segmentRank(now); segment > 0 && score >= 0 && segment > score {
			audit["media_segment_x100"] = int(segment * 100)
		}
		audit["media_tcp_score_x100"] = int(score * 100)
		if !ok {
			audit["media_tcp_no_history"] = 1
		}
	}
	if score <= 1 {
		return 0
	}
	// Only completed high-throughput evidence earns extra time. Failures
	// immediately revoke that evidence through streamStatus.score.
	wait := time.Duration(350+50*score) * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok && wait > time.Until(deadline)/3 {
		return time.Until(deadline) / 3
	}
	return wait
}
