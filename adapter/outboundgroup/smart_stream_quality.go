package outboundgroup

import (
	"math"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

const (
	streamUDPWeakBytes = 128 << 10
	streamUDPWeakLife  = 2 * time.Second
	plainUDPMinUpload  = 1200
	plainUDPReplyWait  = 2 * time.Second
	streamMemory       = 45 * time.Minute
	streamIssueWindow  = 30 * time.Minute
	streamFastRate     = 1 << 20
	streamLowRate      = 512 << 10
	streamSlowRate     = 192 << 10
)

// A live speed signal is provisional. Only distinct completed transfers
// contribute to the longer history for this CDN, transport and route.
type streamStatus struct {
	silence                        udpSilence
	segments                       segmentHistory
	hint                           smart.MediaSample
	wave                           udpWave
	lastReply, lastMiss, missUntil time.Time
	pendingUntil                   time.Time
	dials                          *streamDialHistory
	until, fastUntil, lastSlow     time.Time
	replyUntil, bulkUntil          time.Time
	penaltyFlow                    string
	lastSevere                     time.Time
	probation                      time.Duration
	lastIssue, priorIssue          time.Time
	recent                         [8]streamProof
	next                           int
	promotions                     uint8
}

type streamProof struct {
	short          bool
	at             time.Time
	rate           float64
	bytes, firstMS int64
}

func (v *streamStatus) issue(start, now time.Time) {
	v.replyUntil, v.bulkUntil = time.Time{}, time.Time{}
	v.fastUntil = time.Time{}
	if start.Before(v.lastIssue) {
		return
	}
	v.hint = smart.MediaSample{At: now.UnixMilli()}
	v.priorIssue, v.lastIssue = v.lastIssue, now
}

func (v streamStatus) repeated(now time.Time) bool {
	return !v.priorIssue.IsZero() && now.Sub(v.priorIssue) < streamIssueWindow
}

func (v streamStatus) avoided(now time.Time) bool {
	return now.Before(v.missUntil) || now.Before(v.until) || v.repeated(now) && now.Sub(v.lastIssue) < 10*time.Minute
}

func (v streamStatus) unreliable(now time.Time) bool {
	return !v.lastIssue.IsZero() && (now.Sub(v.lastIssue) < 15*time.Minute || v.repeated(now))
}

// Reliability dominates rate. A single burst cannot beat a proven transfer.
// Cap throughput and byte credit so one very large transfer cannot dominate.
func (v streamStatus) score(now time.Time) float64 {
	if v.avoided(now) || v.unreliable(now) {
		return -1
	}
	total, weight, evidence, capacity := 0., 0., 0., 0.
	var newest time.Time
	for _, p := range v.recent {
		if p.at.IsZero() || !p.at.After(v.lastIssue) || !p.at.After(v.lastSlow) || now.Sub(p.at) >= streamMemory {
			continue
		}
		w := math.Min(1, float64(p.bytes)/(8<<20))
		if p.short {
			w *= .5
		}
		// Decay relative influence separately from the minimum byte evidence.
		evidence += w
		if p.at.After(newest) {
			newest = p.at
		}
		w *= math.Exp2(-now.Sub(p.at).Minutes() / 5)
		capacity += w * p.rate
		total += w * math.Min(4, math.Log2(1+p.rate/streamLowRate)) / (1 + float64(p.firstMS)/2000)
		weight += w
	}
	score := 0.
	if now.Before(v.replyUntil) {
		score = .2
	}
	if now.Before(v.bulkUntil) {
		score = .6
	}
	if now.Before(v.fastUntil) {
		score = 1
	}
	if evidence >= 1 && capacity/weight >= streamFastRate && total/weight >= .75 {
		freshness := math.Exp2(-math.Max(0, now.Sub(newest).Minutes()) / 15)
		score = 2 + freshness*total/weight
	}
	// During readmission, a small reply cannot restore first choice.
	// A completed transfer with sufficient capacity can.
	if age := now.Sub(v.lastSevere); score <= 1 && age < v.probation && v.probation > 0 {
		return -.5 * (1 - float64(age)/float64(v.probation))
	}
	return score
}

// An old flow cannot cancel another connection's newer penalty.
func (v *streamStatus) live(action string, d *smartDelivery, now time.Time) bool {
	switch action {
	case "media_udp_silent", "media_slow", "media_limited", "media_late":
		if action == "media_limited" && v.avoided(now) {
			return false
		}
		if action == "media_udp_silent" {
			v.issue(d.started, now)
		} else {
			if d.started.Before(v.lastIssue) || d.started.Before(v.lastSlow) && d.FlowID != v.penaltyFlow {
				return false
			}
			v.hint = smart.MediaSample{At: now.UnixMilli(), Slow: action == "media_slow"}
			if action == "media_slow" {
				window := streamIssueWindow / 2
				if now.Sub(v.lastSevere) < streamIssueWindow && d.started.After(v.lastSevere) {
					window = streamIssueWindow
				}
				v.lastSevere, v.probation = now, window
			}
			v.lastSlow = now
			v.bulkUntil, v.replyUntil = time.Time{}, time.Time{}
		}
		v.fastUntil = time.Time{}
		if action != "media_limited" {
			v.until = now.Add(2 * time.Minute)
		}
		v.penaltyFlow = d.FlowID
	case "media_recovered":
		if v.penaltyFlow != d.FlowID || v.penaltyFlow == "" || d.started.Before(v.lastIssue) {
			return false
		}
		v.until = time.Time{}
		v.probation = 0
		v.hint = smart.MediaSample{}
		// Keep the owner so a later drop on this same live flow can be detected.
		if !v.unreliable(now) {
			v.fastUntil = now.Add(5 * time.Minute)
		}
	case "media_fast":
		if v.avoided(now) || v.unreliable(now) || d.started.Before(v.lastIssue) || d.started.Before(v.lastSlow) {
			return false
		}
		v.fastUntil = now.Add(5 * time.Minute)
	default:
		return false
	}
	return true
}

// Short TCP segments are ordering evidence only. Exclude overlap and
// include connection overhead so parallel bursts cannot prove capacity.
type segmentHistory struct {
	last  time.Time
	count int
	rate  float64
}

func (v *streamStatus) recordSegment(d *smartDelivery, now time.Time) {
	h := &v.segments
	if d.started.Before(h.last) {
		return
	}
	if now.Sub(h.last) > 90*time.Second || !h.last.After(v.lastIssue) || !h.last.After(v.lastSlow) {
		*h = segmentHistory{}
	}
	h.last = now
	if d.ShortRate < streamLowRate || *d.FirstResponseMS >= 1000 {
		h.count, h.rate = 0, 0
		return
	}
	if h.count == 0 {
		h.rate = d.ShortRate
	} else {
		h.rate = (h.rate + d.ShortRate) / 2
	}
	h.count++
}

func (v streamStatus) segmentRank(now time.Time) float64 {
	h := v.segments
	if h.count < 3 || now.Sub(h.last) >= 90*time.Second || !h.last.After(v.lastIssue) || !h.last.After(v.lastSlow) {
		return 0
	}
	return .5 + .4*math.Min(1, h.rate/streamFastRate)
}

func (s *Smart) streamResult(d *smartDelivery, now time.Time) bool {
	if d.stream == "" && d.Network == "udp" && d.business != "" && d.EndpointID != "" {
		return s.udpReplyEvidence(d, now)
	}
	if d.stream == "" || d.EndpointID == "" {
		return false
	}
	net := C.TCP
	if d.Network == "udp" {
		net = C.UDP
	} else if d.Network != "tcp" {
		return false
	}
	failed := d.Outcome == "handshake_error" || d.Outcome == "no_response" || d.Outcome == "transport_error" || d.Outcome == "response_then_error" && d.Downloaded >= 256<<10
	responded := d.Outcome == "response" && d.FirstResponseMS != nil && *d.FirstResponseMS >= 0 && d.Downloaded > 0
	// Keep the full connection overhead. Two independent short completions
	// are the minimum to earn the credit of one full sustained transfer.
	rate := d.SustainedRate
	segment := net == C.TCP && d.Downloaded >= 1<<20 && d.Downloaded <= 4<<20 && d.Uploaded > 0 && d.Uploaded <= d.Downloaded/8
	short := responded && rate == 0 && (d.Downloaded >= 2<<20 || segment) && d.LifetimeMS >= 1000 && d.LifetimeMS <= 10000 && *d.FirstResponseMS < d.LifetimeMS
	if short {
		rate = float64(d.Downloaded) * 1000 / float64(d.LifetimeMS)
		d.ShortRate = rate
	}
	proven := responded && d.Downloaded >= 1<<20 && rate > 0 && (!short || d.Downloaded >= 2<<20)
	// A late small reply is a temporary quality signal, not a transport fault.
	slow := responded && (net == C.TCP && lateSmallReply(*d.FirstResponseMS, d.Downloaded) ||
		d.SustainedRate > 0 && d.SustainedRate < streamSlowRate && d.Downloaded >= 1<<20)
	weak := net == C.UDP && (d.unanswered(now, 1200, 500*time.Millisecond) || weakUDPReply(d))
	if !slow && !weak && !failed && !proven && !(segment && short) && !(net == C.UDP && responded) {
		return false
	}
	key := streamKey{d.stream, d.EndpointID, net}
	var sample smart.MediaSample
	s.streams().Compute(key, func(v streamStatus, _ bool) (streamStatus, bool) {
		if weak {
			failed = v.shortMiss(d, now)
		} else if failed {
			v.issue(d.started, now)
		} else if slow {
			// Closing a flow already sampled live must not renew its cooldown.
			action := "media_slow"
			if d.Downloaded < 256<<10 {
				action = "media_late"
			}
			slow = !d.started.Before(v.lastSlow) && v.live(action, d, now)
		} else if !d.started.Before(v.lastIssue) && !d.started.Before(v.lastSlow) {
			if net == C.UDP {
				v.mediaReply(d.started, now)
				if d.udpDialMS > 0 {
					// Cache readers hold immutable snapshots outside the lock.
					var h streamDialHistory
					if v.dials != nil {
						h = *v.dials
					}
					h.add(now, d.udpDialMS)
					v.dials = &h
				}
				if d.Downloaded >= 1<<20 && (rate == 0 || rate >= streamSlowRate) {
					v.bulkUntil = now.Add(5 * time.Minute)
				}
			}
			if segment && short {
				v.recordSegment(d, now)
			}
			if !proven {
				return v, false
			}
			if !short && d.Downloaded >= 8<<20 && rate >= streamFastRate {
				v.hint = smart.MediaSample{At: now.UnixMilli(), Rate: int64(rate)}
				sample = v.hint
			} else if v.hint.Rate > 0 {
				v.hint = smart.MediaSample{}
			}
			v.recent[v.next] = streamProof{short: short, at: now, rate: rate, bytes: d.Downloaded, firstMS: *d.FirstResponseMS}
			v.next = (v.next + 1) % len(v.recent)
		}
		if slow || failed {
			if weak {
				v.hint = smart.MediaSample{At: now.UnixMilli()}
			}
			sample = v.hint
		}
		return v, false
	})
	if sample.At == now.UnixMilli() && sample.At > 0 {
		s.saveMedia(key, d.started, sample)
	}
	return failed || slow
}

func (v *streamStatus) shortMiss(d *smartDelivery, now time.Time) bool {
	prefix := "media_udp_short_"
	if d.stream == "" {
		prefix = "udp_"
	} else if weakUDPReply(d) {
		prefix = "media_udp_weak_"
	}
	d.HealthAction = v.missAction(d, now, prefix)
	return d.HealthAction == prefix+"avoid"
}

func (v *streamStatus) missAction(d *smartDelivery, now time.Time, prefix string) string {
	if d.started.Before(v.lastIssue) || d.started.Before(v.lastMiss) || d.started.Before(v.lastReply) || v.avoided(now) {
		return ""
	}
	repeat := !v.lastMiss.IsZero() && now.Sub(v.lastMiss) < 90*time.Second
	v.lastMiss = now
	if repeat {
		v.missUntil = now.Add(45 * time.Second)
		return prefix + "avoid"
	}
	return prefix + "miss"
}

// Keep a recent large delivery above a small reply for backup selection,
// without promoting it to first choice or overriding a failure.
func (v streamStatus) backupScore(now time.Time) float64 {
	score := v.score(now)
	if score < 0 {
		return score
	}
	if now.Before(v.bulkUntil.Add(10*time.Minute)) && score < .4 {
		score = .4
	}
	if !v.lastMiss.IsZero() && now.Sub(v.lastMiss) < 90*time.Second && score < 1 {
		return -.25
	}
	if score == 0 && now.Before(v.pendingUntil) {
		return -.5
	}
	return score
}

func (v *streamStatus) mediaReply(start, now time.Time) {
	if start.Before(v.lastIssue) || !v.confirmReply(start, now) {
		return
	}
	v.pendingUntil = time.Time{}
	v.replyUntil = now.Add(2 * time.Minute)
}

func (v *streamStatus) confirmReply(start, now time.Time) bool {
	if start.Before(v.lastMiss) || start.Before(v.lastReply) {
		return false
	}
	v.lastReply = now
	v.lastMiss, v.missUntil = time.Time{}, time.Time{}
	return true
}

// A media UDP response with only handshake-sized data is not sustained delivery.
// Require a completed, independent weak response before avoiding an exit.
func weakUDPReply(d *smartDelivery) bool {
	if d == nil || d.stream == "" || d.Network != "udp" {
		return false
	}
	// UDP association teardown may be reported as unobserved when the
	// callback never sees a qualifying first read. A small, long-lived
	// media transfer is still weak video evidence in that state.
	if d.Outcome != "unobserved" && (d.Outcome != "response" || d.FirstResponseMS == nil) {
		return false
	}
	return weakPayload(d.Uploaded, d.Downloaded, time.Duration(d.LifetimeMS)*time.Millisecond)
}

func weakPayload(up, down int64, age time.Duration) bool {
	return down > 0 && down < streamUDPWeakBytes && age >= streamUDPWeakLife && up >= 2400
}

// Count non-overlapping failures over a longer window than the short
// burst guard. A single silent destination cannot escalate an entire route.
type udpSilence struct {
	last, previous, other time.Time
	until                 time.Time
	target                string
}

func (u *udpSilence) restricted(now time.Time) bool {
	return now.Before(u.until)
}

func (u *udpSilence) note(target string, now time.Time) bool {
	if target == "" {
		return u.restricted(now)
	}
	// The two most recent misses bound the count. The most recent
	// different target proves diversity in the same rolling window.
	const window = 30 * time.Minute
	if u.target != target {
		u.other = u.last
		u.target = target
	}
	if u.restricted(now) || now.Sub(u.previous) < window && now.Sub(u.other) < window {
		u.until = now.Add(window)
	}
	u.previous, u.last = u.last, now
	return u.restricted(now)
}

// One admission per minute while waiting for an actual reply. Concurrent
// lookups share the lease by route fingerprint, including renamed aliases.
func (s *Smart) admitUDPTrial(key streamKey, now time.Time) (allowed bool) {
	s.streams().Compute(key, func(v streamStatus, found bool) (streamStatus, bool) {
		if !v.silence.restricted(now) {
			allowed = !v.avoided(now)
			return v, !found
		}
		if !v.avoided(now) && !now.Before(v.pendingUntil) {
			v.pendingUntil = now.Add(time.Minute)
			allowed = true
		}
		return v, false
	})
	return
}

// Plain UDP has no throughput target. Require two independent unanswered
// writes within the same business policy and never promote a small reply.
func (s *Smart) udpReplyEvidence(d *smartDelivery, now time.Time) (avoid bool) {
	reply := d.Outcome == "response" && d.Downloaded > 0 && d.FirstResponseMS != nil
	if d.mixed.Load() || !reply && !d.unanswered(now, plainUDPMinUpload, plainUDPReplyWait) {
		return false
	}
	key := streamKey{"udp:" + d.business, d.EndpointID, C.UDP}
	s.streams().Compute(key, func(v streamStatus, found bool) (streamStatus, bool) {
		if reply {
			if v.confirmReply(d.started, now) {
				if v.silence.restricted(now) {
					d.HealthAction = "udp_path_recovered"
				}
				v.silence = udpSilence{}
				v.pendingUntil = time.Time{}
			}
			return v, !found
		}
		avoid = v.shortMiss(d, now)
		if d.HealthAction != "" && v.silence.note(d.TargetTag, now) {
			v.missUntil = now.Add(5 * time.Minute)
			d.HealthAction = "udp_path_avoid"
			avoid = true
		}
		return v, false
	})
	return
}

func (d *smartDelivery) unanswered(now time.Time, bytes int64, wait time.Duration) bool {
	written := d.written.Load()
	return d.Outcome == "unobserved" && d.Downloaded == 0 && d.first.Load() == 0 && !d.mixed.Load() && d.Uploaded >= bytes && !written.IsZero() && now.Sub(written) >= wait
}
