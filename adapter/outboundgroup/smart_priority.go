package outboundgroup

import (
	"context"
	"sort"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type cacheReason string

const (
	cacheMiss       cacheReason = "cache_miss"
	cacheExpired    cacheReason = "cache_expired"
	cacheChanged    cacheReason = "cache_changed"
	cacheTargetSkip cacheReason = "cache_target_skip"
	cacheExitSkip   cacheReason = "cache_exit_skip"
)

type smartPrioritySelection struct {
	cacheReason cacheReason
	media       *streamAudit
	entry       smart.UnwrapMap
	reselect    bool
	eligible    map[string]C.Proxy
}

func (s *Smart) eligibleMembers(metadata *C.Metadata, members []C.Proxy, udp bool) map[string]C.Proxy {
	return s.eligibleAudited(metadata, members, udp, nil)
}

func (s *Smart) eligibleAudited(metadata *C.Metadata, members []C.Proxy, udp bool, audit map[string]int) map[string]C.Proxy {
	return s.eligibleWithReasons(metadata, members, udp, audit, nil)
}
func (s *Smart) eligibleWithReasons(metadata *C.Metadata, members []C.Proxy, udp bool, audit map[string]int, reasons map[string]string) map[string]C.Proxy {
	blocked := s.store.GetBlockedNodes(s.Name(), s.configName)
	target, extra := failLookupTargets(metadata, udp)
	failed, targetBlocked := s.store.GetHostStatus(s.Name(), s.configName, target, int(s.hostFailLimit.Load()), extra...)
	now := time.Now()
	idFor := s.memberIDs(members)
	eligible := make(map[string]C.Proxy, len(members))
	for _, p := range members {
		name := p.Name()
		delete(eligible, name)
		id := idFor(p)
		failure := hostFailure(failed, name, id)
		reason := ""
		switch {
		case udp && !p.SupportUDP():
			reason = "unsupported"
		case blocked[id]:
			reason = "blocked"
		case failure != 0 && (!targetBlocked || failure == 1):
			reason = "target_blocked"
		case !p.AliveForTestUrl(s.testUrl):
			reason = "unhealthy"
		case s.exitWatch.Defer(metadata.WildcardTarget, id, now, smart.ProbeTimeout):
			reason = "exit_deferred"
		default:
			eligible[name] = p
		}
		if reason != "" && reasons != nil {
			reasons[name] = reason
		}
		if reason != "" && audit != nil {
			audit[reason]++
		}
	}
	if audit != nil {
		audit["eligible"] = len(eligible)
	}
	return eligible
}

func (s *Smart) checkTCPPriority(metadata *C.Metadata, members []C.Proxy, entry smart.UnwrapMap) smartPrioritySelection {
	selection := smartPrioritySelection{entry: entry}
	if len(entry.Proxies) == 0 {
		return selection
	}
	factor := s.getPriorityFactor(entry.Proxies[0])
	interval := s.priorityRecheckInterval
	if interval <= 0 {
		interval = rankingInterval
	}
	due := entry.SelectedAt.IsZero() || time.Since(entry.SelectedAt) >= interval
	for _, p := range members {
		name := p.Name()
		if s.getPriorityFactor(name) <= factor || !p.AliveForTestUrl(s.testUrl) {
			continue
		}
		if selection.eligible == nil {
			selection.eligible = s.eligibleMembers(metadata, members, false)
		}
		p = selection.eligible[name]
		if p == nil {
			continue
		}
		if _, previouslyEligible := entry.EligibleHigher[name]; due || !previouslyEligible {
			selection.reselect = true
			break
		}
		for _, sample := range p.DelayHistoryForTestUrl(s.testUrl) {
			if sample.Delay == 0 && sample.Time.After(entry.SelectedAt) {
				selection.reselect = true
				break
			}
		}
		if selection.reselect {
			break
		}
	}
	return selection
}

func (s *Smart) priorityCandidates(members, ranked []C.Proxy, selection smartPrioritySelection) []C.Proxy {
	ordered := make([]C.Proxy, 0, len(selection.eligible))
	seen := make(map[string]bool, len(selection.eligible))
	for _, candidates := range [][]C.Proxy{ranked, members} {
		for _, p := range candidates {
			name := p.Name()
			if current := selection.eligible[name]; current != nil && !seen[name] {
				ordered = append(ordered, current)
				seen[name] = true
			}
		}
	}
	factor := func(p C.Proxy) float64 { return s.getPriorityFactor(p.Name()) }
	sort.SliceStable(ordered, func(i, j int) bool { return factor(ordered[i]) > factor(ordered[j]) })
	if len(ordered) <= maxSelected {
		return ordered
	}

	chosen := make(map[string]bool, maxSelected)
	tiers := make(map[float64]bool, maxSelected)
	if winner := selection.eligible[selection.entry.Proxies[0]]; winner != nil {
		chosen[winner.Name()] = true
		tiers[factor(winner)] = true
	}
	for _, p := range ordered {
		if len(chosen) == maxSelected {
			break
		}
		if !tiers[factor(p)] {
			chosen[p.Name()] = true
			tiers[factor(p)] = true
		}
	}
	for _, p := range ordered {
		if len(chosen) == maxSelected {
			break
		}
		chosen[p.Name()] = true
	}
	limited := make([]C.Proxy, 0, maxSelected)
	for _, p := range ordered {
		if chosen[p.Name()] {
			limited = append(limited, p)
		}
	}
	return limited
}

func (s *Smart) priorityDialStages(proxies []C.Proxy) []smartTCPDialStage {
	var stages []smartTCPDialStage
	for begin := 0; begin < len(proxies); {
		end := begin + 1
		factor := s.getPriorityFactor(proxies[begin].Name())
		for end < len(proxies) && s.getPriorityFactor(proxies[end].Name()) == factor {
			end++
		}
		stages = append(stages, smartTCPDialStage{begin: begin, end: end})
		begin = end
	}
	return stages
}

func (s *Smart) adoptWinner(ctx context.Context, metadata *C.Metadata, p C.Proxy, cached []string, members []C.Proxy, priority smartPrioritySelection, fixed bool) []string {
	name := p.Name()
	s.winnerMu.Lock()
	defer s.winnerMu.Unlock()
	selected := s.selected.Load()
	if ctx.Err() != nil || s.ctx.Err() != nil || (fixed && selected != name) || (!fixed && selected != "") {
		return nil
	}
	if !sameRecoveryMembers(s.GetProxies(false), members) || (!fixed && s.downloadCooling(metadata, routeID(p))) {
		return nil
	}
	key := s.unwrapKey(metadata)
	current, expired := s.store.GetUnwrapEntry(s.Name(), s.configName, key)
	endpoint := routeID(p)
	hardPriority := metadata.NetWork == C.TCP && !fixed && !s.prioritySortOnly && len(s.policyPriority) > 0
	if len(cached) != 0 && len(current.Proxies) != 0 && &cached[0] == &current.Proxies[0] && cached[0] == name && matchesWinner(p, current.EndpointID) && !priority.reselect &&
		(!hardPriority || !current.SelectedAt.IsZero()) && !expired {
		return current.Proxies
	}
	var higher map[string]struct{}
	var at time.Time
	if hardPriority {
		at = time.Now()
		eligible := priority.eligible
		if eligible == nil {
			eligible = s.eligibleMembers(metadata, members, false)
		}
		higher = make(map[string]struct{})
		factor := s.getPriorityFactor(name)
		for candidate := range eligible {
			if s.getPriorityFactor(candidate) > factor {
				higher[candidate] = struct{}{}
			}
		}
	}
	winner := s.store.PublishRouteWinner(s.Name(), s.configName, key, cached, name, endpoint, at, higher)
	if winner != nil {
		s.closeSameConnection(metadata, name, metadata.SmartTarget, false)
	}
	return winner
}

// A backup pool is already ordered by actual delivery, independent hops
// and health. Native filtering may remove members but its probe-delay sort
// must not undo that order. Honor pins and explicit priority policies.
func (s *Smart) dialCandidates(ctx context.Context, m *C.Metadata, pool []C.Proxy, tcp bool) ([]C.Proxy, bool, bool, []string, smartPrioritySelection) {
	selected, pinned, keep, cached, priority := s.selectCandidates(m, pool, tcp)
	if tcp && s.adaptive == nil && s.selected.Load() == "" && streamScope(m) != "" && statistic.SmartTrafficObservationEnabled() {
		priority.media = s.mediaAudit(m, s.GetProxies(false), pool, selected, time.Now())
	}
	if !keep && !priority.reselect && !s.isBackup(ctx) && (!pinned || len(cached) > 0) {
		if ranked, changed := s.preferStreamAudited(m, pool, selected, pinned, priority.media); changed {
			selected, pinned = ranked, false
		}
	}
	if s.adaptive != nil && s.isBackup(ctx) && !pinned && len(s.policyPriority) == 0 && len(selected) > 1 && !s.suppressStats.Load() {
		index := make(map[string]int, len(pool))
		for i, p := range pool {
			index[p.Name()] = i
		}
		sort.SliceStable(selected, func(i, j int) bool { return index[selected[i].Name()] < index[selected[j].Name()] })
	}
	return selected, pinned, keep, cached, priority
}
