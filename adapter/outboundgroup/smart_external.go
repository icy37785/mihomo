package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type smartExternalChoice struct {
	proxy            C.Proxy
	selection        smartexternal.Selection
	reason           string
	started          time.Time
	fallbackAt       time.Time
	preferredOutcome string
	flowID           string
	groups           []string
	calibration      smartCalibration
}

func (s *Smart) externalChoice(ctx context.Context, m *C.Metadata, members, native []C.Proxy, pinned, allow bool) smartExternalChoice {
	var c smartExternalChoice
	if len(native) == 0 || m.Type == C.INNER || s.selected.Load() != "" {
		return c
	}
	if allow && s.preserveActiveConnections {
		q := smartexternal.RequestScope(ctx, m, s.Name())
		c.selection = smartexternal.Default.SelectionWithInterval(ctx, q, time.Now(), func(purpose string) uint64 {
			c.calibration = s.feedback.calibration(q.ConfigurationID, q.Network, purpose)
			return c.calibration.TrialInterval
		})
		if c.selection.Trial || c.selection.HasBonus {
			s.rankExternal(&c, m, members, native[0], pinned)
		}
	}
	// 观测原生样本作对照，不重复消费探索次数，也不改变普通选路。
	if c.selection.Comparison == nil && (statistic.SmartTrafficObservationEnabled() || c.selection.RequestPolicyVersion != "") {
		name := native[0].Name()
		c.selection.Comparison = &smartexternal.SelectionComparison{PreferredNode: name, UnweightedFirst: name, WeightedFirst: name, CacheState: "unknown", NativePreferenceChange: "unknown"}
	}
	if c.selection.Comparison != nil && c.selection.Revision == 0 {
		c.groups = smartexternal.RequestScope(ctx, m, s.Name()).Chains
		if len(c.groups) == 0 {
			c.groups = []string{s.Name()}
		}
	}
	if cmp := c.selection.Comparison; cmp != nil {
		if pinned {
			cmp.CacheState, cmp.CachedNode, cmp.NativePreferenceChange = "reusable", native[0].Name(), "same"
			if cmp.PreferredNode != cmp.CachedNode {
				cmp.NativePreferenceChange = "changed"
			}
		}
		if c.selection.RequestPolicyVersion != "" {
			cmp.CalibrationFactor = c.calibration.RewardFactor
		}
		c.flowID = utils.NewUUIDV4().String()
		c.started = time.Now()
	}
	return c
}

func (s *Smart) rankExternal(c *smartExternalChoice, metadata *C.Metadata, members []C.Proxy, incumbent C.Proxy, pinned bool) {
	selection := &c.selection
	udp := metadata.NetWork == C.UDP
	members = s.downloadCandidates(metadata, members)
	names, weights := s.freshCandidateNames(metadata.SmartTarget, udp)
	candidates, _ := s.filterProxies(metadata, metadata.WildcardTarget, names, weights, members, len(members), udp, nil)
	eligible := s.eligibleMembers(metadata, members, udp)
	tier := s.getPriorityFactor(incumbent.Name())
	ordered := make([]string, 0, len(candidates))
	scores := make(map[string]float64, len(names))
	for i, name := range names {
		if i < len(weights) {
			scores[name] = weights[i]
		}
	}
	var unweighted, full, weighted string
	var baseScore, fullScore, adjustedScore float64
	for _, p := range candidates {
		name := p.Name()
		if eligible[name] == nil || p.Type() < C.Shadowsocks && p.Type() != C.Compatible || !s.prioritySortOnly && s.getPriorityFactor(name) != tier || s.exitWatch.Suspected(metadata.WildcardTarget, name) {
			continue
		}
		score, known := scores[name]
		if known && score < smart.AllowedWeight {
			continue
		}
		ordered = append(ordered, name)
		if !known {
			score = 1 / (1 + float64(p.LastDelayForTestUrl(s.testUrl)))
			if s.prioritySortOnly {
				score *= s.getPriorityFactor(name)
			}
		}
		if unweighted == "" || score > baseScore {
			unweighted, baseScore = name, score
		}
		if raw := score * (1 + selection.Entries[name].EffectivePoints); full == "" || raw > fullScore {
			full, fullScore = name, raw
		}
		if adjusted := score * (1 + c.bonus(name)); weighted == "" || adjusted > adjustedScore {
			weighted, adjustedScore = name, adjusted
		}
	}
	if unweighted == "" {
		return
	}
	name, reason := weighted, "relative_advantage"
	if selection.Trial {
		if challenger := smartexternal.Default.Challenger(*selection, ordered, incumbent.Name(), time.Now()); challenger != "" {
			name, reason = challenger, "trial"
		}
	}
	if name != incumbent.Name() && (reason == "trial" || (pinned || weighted != unweighted) && c.bonus(name) > 0) {
		c.proxy, c.reason = eligible[name], reason
	} else {
		name = incumbent.Name()
	}
	selection.Comparison = &smartexternal.SelectionComparison{Trial: c.reason == "trial", CacheState: "unknown", UnweightedFirst: unweighted, FullRewardFirst: full, WeightedFirst: weighted, RankChanged: unweighted != weighted, PreferredNode: name, NativePreferenceChange: "unknown"}
}

func (c *smartExternalChoice) bonus(node string) float64 {
	points := c.selection.Bonus(node)
	if c.calibration.RewardFactor > 0 {
		points *= c.calibration.RewardFactor
	}
	return points
}

func (c *smartExternalChoice) startFallback() {
	if c.selection.Comparison != nil && c.fallbackAt.IsZero() {
		c.fallbackAt = time.Now()
	}
}

func (c *smartExternalChoice) attempted(node string, elapsed int64, err error) {
	cmp := c.selection.Comparison
	if cmp == nil || node != cmp.PreferredNode {
		return
	}
	cmp.PreferredAttemptMillis = &elapsed
	switch {
	case err == nil:
		c.preferredOutcome = ""
	case errors.Is(err, context.Canceled):
		c.preferredOutcome = "preferred_canceled"
	case isSmartDeadline(err):
		c.preferredOutcome = "preferred_attempt_timeout"
	case tunnel.ShouldStopRetry(err):
		c.preferredOutcome = "preferred_request_error"
	default:
		c.preferredOutcome = "preferred_error"
	}
}

// 只有协调者记录最终结果，竞速输家迟到的错误不计入探索历史。
func (c *smartExternalChoice) record(s *Smart, m *C.Metadata, conn C.Connection, node string, err error) *smartDelivery {
	cmp := c.selection.Comparison
	if cmp == nil {
		return nil
	}
	now := time.Now()
	elapsed := now.Sub(c.started).Milliseconds()
	cmp.SelectionElapsedMillis = &elapsed
	cmp.PreferredEvidence = c.selection.PreferredEvidence(cmp.PreferredNode)
	if cmp.PreferredEvidence != nil {
		cmp.PreferredEvidence.EffectivePoints = c.bonus(cmp.PreferredNode)
	}
	reason := "native"
	if err != nil {
		reason = "dial_failed"
		if errors.Is(err, context.Canceled) {
			reason = "canceled"
		} else if isSmartDeadline(err) {
			reason = "deadline"
		} else if tunnel.ShouldStopRetry(err) {
			reason = "request_error"
		}
	} else if node != cmp.PreferredNode {
		reason = "preferred_dial_fallback"
		cmp.FallbackReason = c.preferredOutcome
		if cmp.FallbackReason == "" {
			cmp.FallbackReason = "preferred_race_lost"
		}
		if !c.fallbackAt.IsZero() {
			wait := c.fallbackAt.Sub(c.started).Milliseconds()
			cmp.FallbackElapsedMillis = &wait
		}
	} else if c.proxy != nil {
		reason = c.reason
	}
	d := c.selection.Receipt(node, reason, now)
	d.FlowID = c.flowID
	d.EffectivePoints = c.bonus(node)
	if conn == nil {
		d.Event = "external_reward_failed"
		d.Chains = nil
		cmp.FallbackReason = c.preferredOutcome
	} else if c.selection.Revision != 0 {
		if chain, ok := c.selection.ResolvedChain(node, conn.Chains(), s.Name()); ok {
			d.Chains = chain
			if cmp.Trial && (node == cmp.PreferredNode || cmp.FallbackReason == "preferred_error") {
				smartexternal.Default.RecordTrialDial(c.selection, cmp.PreferredNode, node == cmp.PreferredNode, now)
			}
		} else {
			d.Applied = false
			d.WinnerRecheck = "chain_mismatch"
			d.Chains = append(append(C.Chain(nil), conn.Chains()...), s.Name())
		}
	}
	if c.selection.Revision == 0 {
		id := smartexternal.Default.Identity()
		d.RuntimeID, d.ConfigurationID, d.CoreVersion = id.RuntimeID, m.ObservationConfigurationID, id.CoreVersion
		d.Destination, d.SourceIP, _ = smartexternal.TrafficScope(m)
		d.Network = m.NetWork.String()
		d.Event = "smart_route_failed"
		if conn != nil {
			d.Event = "smart_route_selected"
			d.Chains = append(append(C.Chain(nil), conn.Chains()...), c.groups...)
		}
	}
	if d.RequestPurpose == "" {
		d.RequestPurpose = smartRequestPurpose(m)
	}
	if c.selection.Revision != 0 {
		smartLogExternalDecision(d)
	} else {
		logSmartDecision(d)
	}
	if err != nil || d.WinnerRecheck == "chain_mismatch" {
		return nil
	}
	return newSmartDelivery(d, node)
}

func (c *smartExternalChoice) isExternal(p C.Proxy) bool {
	return c.proxy != nil && c.proxy.Name() == p.Name()
}

func (c *smartExternalChoice) withoutPreferred(native []C.Proxy) []C.Proxy {
	kept := native[:0]
	for _, p := range native {
		if !c.isExternal(p) {
			kept = append(kept, p)
		}
	}
	return kept
}

func (s *Smart) acceptExternal(c *smartExternalChoice, m *C.Metadata, members []C.Proxy, conn C.Connection) bool {
	if !c.matchesChain(conn, s.Name()) {
		c.preferredOutcome = "preferred_chain_mismatch"
		return false
	}
	if !s.externalChoiceCurrent(*c, members) {
		c.preferredOutcome = "preferred_stale"
		return false
	}
	name := c.proxy.Name()
	if s.eligibleMembers(m, s.downloadCandidates(m, members), m.NetWork == C.UDP)[name] == nil || s.exitWatch.Suspected(m.WildcardTarget, name) {
		c.preferredOutcome = "preferred_ineligible"
		return false
	}
	return true
}

func (c smartExternalChoice) matchesChain(conn C.Connection, group string) bool {
	_, ok := c.selection.ResolvedChain(c.proxy.Name(), conn.Chains(), group)
	return ok
}

func (s *Smart) externalChoiceCurrent(choice smartExternalChoice, members []C.Proxy) bool {
	return choice.proxy != nil && s.selected.Load() == "" && s.ctx.Err() == nil && sameRecoveryMembers(s.GetProxies(false), members) && smartexternal.Default.Current(choice.selection, choice.proxy.Name(), time.Now())
}

func externalBudget(ctx context.Context) time.Duration {
	budget := C.DefaultTCPTimeout / 3
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline) / 3; remaining < budget {
			budget = remaining
		}
	}
	return budget
}

func smartLogExternalDecision(decision smartexternal.Decision) {
	data, err := json.Marshal(decision)
	if err != nil {
		log.Warnln("[SmartExternalReward] encode decision: %v", err)
		return
	}
	log.Debugln("[SmartExternalReward] %s", data)
}
