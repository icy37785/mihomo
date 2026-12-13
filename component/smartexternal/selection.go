package smartexternal

import (
	"context"
	"encoding/json"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"golang.org/x/exp/slices"
	"golang.org/x/net/publicsuffix"
)

type requestKey struct{}
type requestScopes struct {
	mu   sync.Mutex
	seen map[string]bool
}

// Tunnel retries and UDP cooldown reselections reuse the same request budget.
func WithRequest(ctx context.Context) context.Context {
	if ctx.Value(requestKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, requestKey{}, &requestScopes{})
}
func firstRequest(ctx context.Context, key string) bool {
	r, _ := ctx.Value(requestKey{}).(*requestScopes)
	if r == nil {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen[key] {
		return false
	}
	if r.seen == nil {
		r.seen = map[string]bool{}
	}
	r.seen[key] = true
	return true
}

type groupRouteKey struct{}
type groupHop struct {
	name  string
	outer *groupHop
}

func WithGroup(ctx context.Context, p C.ProxyAdapter) context.Context {
	if ctx.Value(requestKey{}) == nil || p.Type() < C.Relay || p.Type() > C.Smart {
		return ctx
	}
	outer, _ := ctx.Value(groupRouteKey{}).(*groupHop)
	return context.WithValue(ctx, groupRouteKey{}, &groupHop{p.Name(), outer})
}

func RequestScope(ctx context.Context, m *C.Metadata, group string) Scope {
	if m.Type == C.INNER || !m.SrcIP.IsValid() || m.ObservationConfigurationID == "" {
		return Scope{}
	}
	host, source, family := TrafficScope(m)
	q := Scope{Identity: Identity{ConfigurationID: m.ObservationConfigurationID}, SourceIP: source, Host: host, Network: m.NetWork.String(), AddressFamily: family}
	hop, _ := ctx.Value(groupRouteKey{}).(*groupHop)
	if hop == nil || hop.name != group {
		q.Chains = append(q.Chains, group)
	}
	for ; hop != nil; hop = hop.outer {
		q.Chains = append(q.Chains, hop.name)
	}
	return q
}

// TrafficScope is shared by the dial-time matcher and the traffic producers.
func TrafficScope(m *C.Metadata) (host, source, family string) {
	host, family = m.ObservationHost, "unknown"
	if host == "" {
		host = m.Host
	}
	if m.SrcIP.IsValid() {
		source = m.SrcIP.Unmap().String()
	}
	if m.DstIP.IsValid() {
		ip := m.DstIP.Unmap()
		if host == "" {
			host = ip.String()
		}
		family = "ipv6"
		if ip.Is4() {
			family = "ipv4"
		}
	}
	return strings.ToLower(strings.TrimSuffix(host, ".")), source, family
}

func routeKey(source, host, net, family string, groups []string) string {
	data, _ := json.Marshal([]any{source, host, net, family, groups})
	return string(data)
}

type trialState struct {
	lastUsed      time.Time
	requests      uint64
	tried         map[string]uint64
	confirmations map[string]uint64
	trialSequence uint64
	dialResults   map[string]trialDialResult
}

// 新格式按实际 Smart 组、协议和地址族隔离，不要求外层分组相同。
type scopedKey struct {
	group, network, family string
}

type sourceHost struct {
	source, host string
}

// 每份证据只存一次。空键为已分类证据，其余分别按来源、主机和二者组合索引。
type evidenceBuckets map[sourceHost][]*Entry

func normalizeHost(host string) string { return strings.ToLower(strings.TrimSuffix(host, ".")) }

func evidenceOrder(a, b *Entry) bool {
	if a.Points != b.Points {
		return a.Points > b.Points
	}
	if !a.EvidenceAt.Equal(b.EvidenceAt) {
		return a.EvidenceAt.After(b.EvidenceAt)
	}
	return a.ID < b.ID
}

func (s *Store) indexRoutes(now time.Time) {
	routes := map[string][]Entry{}
	scoped := map[scopedKey]map[string]evidenceBuckets{}
	if s.snapshot.Mode == "apply" {
		for i := range s.snapshot.Entries {
			e := &s.snapshot.Entries[i]
			if !now.Before(e.ExpiresAt) {
				continue
			}
			if e.EvidenceKind == "" {
				key := routeKey(e.SourceIP, e.Hosts[0], e.Network, e.AddressFamily, e.Chains[1:])
				routes[key] = append(routes[key], *e)
				continue
			}
			key := scopedKey{e.Chains[1], e.Network, e.AddressFamily}
			if scoped[key] == nil {
				scoped[key] = make(map[string]evidenceBuckets)
			}
			node := e.Chains[0]
			bucket := scoped[key][node]
			if bucket == nil {
				bucket = make(evidenceBuckets)
				scoped[key][node] = bucket
			}
			if e.EvidenceKind == "known_bandwidth" {
				bucket[sourceHost{}] = append(bucket[sourceHost{}], e)
				continue
			}
			host := normalizeHost(e.Hosts[0])
			for _, k := range [...]sourceHost{{e.SourceIP, host}, {host: host}, {source: e.SourceIP}} {
				bucket[k] = append(bucket[k], e)
			}
		}
	}
	for _, exits := range scoped {
		for _, b := range exits {
			for _, list := range b {
				if len(list) > 1 {
					sort.Slice(list, func(i, j int) bool { return evidenceOrder(list[i], list[j]) })
				}
			}
		}
	}
	s.routes = routes
	s.scoped = scoped
	if s.trials == nil {
		s.trials = map[string]*trialState{}
	}
	for key, state := range s.trials {
		if s.snapshot.Mode != "apply" || !now.Before(state.lastUsed.Add(Lifetime)) {
			delete(s.trials, key)
		}
	}
}

type Selection struct {
	Comparison           *SelectionComparison
	RequestPolicyVersion string
	RequestPurpose       string
	RequestFactor        float64
	scope                Scope
	serviceKey           string
	trialScope           *trialState
	trialSequence        uint64
	Trial                bool
	Request              uint64
	Revision             uint64
	Entries              map[string]EvaluatedEntry
	HasBonus             bool
}

func (s *Store) Selection(ctx context.Context, q Scope, now time.Time) Selection {
	return s.SelectionWithInterval(ctx, q, now, nil)
}

func trialGroupKey(q Scope) string {
	groups := q.Chains
	if len(groups) > 1 {
		groups = groups[:1]
	}
	return routeKey("", "", q.Network, "", groups)
}

// interval 仅供新策略读取现有校准值；回调在锁内执行，不得再次进入 Store。
func (s *Store) SelectionWithInterval(ctx context.Context, q Scope, now time.Time, interval func(purpose string) uint64) Selection {
	if q.ConfigurationID == "" || q.Host == "" {
		return Selection{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policyDisabled || q.ConfigurationID != s.identity.ConfigurationID || s.snapshot.Mode != "apply" || now.Before(s.snapshot.AsOf) || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return Selection{}
	}
	key := routeKey(q.SourceIP, q.Host, q.Network, q.AddressFamily, q.Chains)
	policy := s.snapshot.RequestPolicy
	v := Selection{scope: q, Revision: s.snapshot.Revision}
	v.scope.Identity = s.identity
	if policy != nil {
		v.RequestPolicyVersion = policy.Version
		v.RequestPurpose, v.RequestFactor = policy.Match(q.Host, q.Chains)
		v.serviceKey = trialGroupKey(q)
	}
	budgetKey := key
	if policy != nil {
		budgetKey = v.serviceKey
	}
	if !firstRequest(ctx, budgetKey) {
		return Selection{}
	}
	for _, e := range s.routes[key] {
		if !now.Before(e.ExpiresAt) {
			continue
		}
		if v.Entries == nil && policy == nil {
			v.serviceKey = routeKey(q.SourceIP, e.Service, q.Network, q.AddressFamily, q.Chains)
		}
		v.merge(e.Chains[0], s.evaluate(e, now))
	}
	s.considerScoped(&v, q, now)
	if v.Entries == nil && policy == nil {
		// Cold paths also get real trials. LocalClash owns any configured
		// service mapping once a scoped traffic sample has been published.
		host := strings.ToLower(strings.TrimSuffix(q.Host, "."))
		service := host
		if _, err := netip.ParseAddr(host); err != nil {
			if domain, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
				service = domain
			}
		}
		v.serviceKey = routeKey(q.SourceIP, service, q.Network, q.AddressFamily, q.Chains)
	}
	state := s.trials[v.serviceKey]
	if state == nil && len(s.trials) >= 8192 {
		return v
	}
	if state == nil {
		state = &trialState{tried: map[string]uint64{}}
		s.trials[v.serviceKey] = state
	}
	state.lastUsed = now
	state.requests++
	v.Request = state.requests
	step := uint64(10)
	if policy != nil && interval != nil {
		if n := interval(v.RequestPurpose); n > 0 {
			step = n
		}
	}
	v.Trial = state.requests%step == 0
	if v.Trial {
		guard := state
		if policy == nil {
			k := trialGroupKey(q)
			guard = s.trials[k]
			if guard == nil {
				if len(s.trials) >= 8192 {
					v.Trial = false
					return v
				}
				guard = &trialState{tried: map[string]uint64{}}
				s.trials[k] = guard
			}
		}
		guard.lastUsed = now
		guard.trialSequence++
		v.trialScope, v.trialSequence = guard, guard.trialSequence
	}
	return v
}

func (v *Selection) merge(node string, proof EvaluatedEntry) {
	if v.Entries == nil {
		v.Entries = map[string]EvaluatedEntry{}
	}
	// 同一出口只取最优的有效证据，不累加或延长有效期。
	if old, present := v.Entries[node]; !present || evidencePrecedes(proof, old) {
		v.Entries[node] = proof
	}
	v.HasBonus = v.HasBonus || proof.EffectivePoints > 0
}

// 同一快照的衰减比例相同，每桶找到首条有效证据即可停止。
func (s *Store) considerScoped(v *Selection, q Scope, now time.Time) {
	if len(q.Chains) == 0 || len(s.scoped) == 0 {
		return
	}
	exits := s.scoped[scopedKey{q.Chains[0], q.Network, q.AddressFamily}]
	host := normalizeHost(q.Host)
	keys := [...]sourceHost{{}, {q.SourceIP, host}, {host: host}, {source: q.SourceIP}}
	var requestChains []string
	if len(s.revocations) > 0 {
		requestChains = append([]string{""}, q.Chains...)
	}
	for node, bucket := range exits {
		if requestChains != nil {
			requestChains[0] = node
		}
		var chosen EvaluatedEntry
		for _, key := range keys {
			for _, e := range bucket[key] {
				if !now.Before(e.ExpiresAt) {
					continue
				}
				proof := s.evaluate(*e, now)
				if requestChains != nil && s.requestRevoked(*e, requestChains, q, now) {
					proof.Eligibility = "awaiting_revalidation"
					proof.EffectivePoints = 0
				}
				if proof.Eligibility != "eligible" {
					if chosen.ID == "" {
						chosen = proof
					}
					continue
				}
				_, _, factor := evidenceScope(*e, q)
				proof.EffectivePoints *= factor
				if chosen.ID == "" || evidencePrecedes(proof, chosen) {
					chosen = proof
				}
				break
			}
		}
		if chosen.ID != "" {
			v.merge(node, chosen)
		}
	}
}

func evidencePrecedes(proof, old EvaluatedEntry) bool {
	if proof.EffectivePoints != old.EffectivePoints {
		return proof.EffectivePoints > old.EffectivePoints
	}
	if proof.Eligibility == "eligible" && old.Eligibility != "eligible" {
		return true
	}
	if proof.Eligibility != "eligible" && old.Eligibility == "eligible" {
		return false
	}
	if proof.Eligibility == old.Eligibility {
		if !proof.EvidenceAt.Equal(old.EvidenceAt) {
			return proof.EvidenceAt.After(old.EvidenceAt)
		}
		return proof.ID < old.ID
	}
	return false
}

// Reserve the least recently tried eligible alternative. Unsampled paths get
// the first opportunity; the baseline still wins ordinary unscored requests.
func (s *Store) Challenger(v Selection, ordered []string, incumbent string, now time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.trials[v.serviceKey]
	if s.policyDisabled || !v.Trial || state == nil || v.trialScope == nil || s.trials[trialGroupKey(v.scope)] != v.trialScope || v.Revision != s.snapshot.Revision || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return ""
	}
	var chosen string
	var last uint64
	var observed bool
	var confirmation bool
	for _, name := range ordered {
		if name == incumbent || now.Before(v.trialScope.dialResults[name].avoidUntil) {
			continue
		}
		if e, ok := v.Entries[name]; ok && e.Eligibility != "eligible" {
			continue
		}
		n := state.tried[name]
		e, sampled := v.Entries[name]
		confirm := sampled && e.ConfirmationFlow > state.confirmations[name]
		if chosen == "" || (!confirmation && confirm) || (confirmation == confirm && (n < last || (n == last && observed && !sampled))) {
			confirmation = confirm
			observed = sampled
			chosen = name
			last = n
		}
	}
	if chosen != "" {
		state.tried[chosen] = v.Request
		if confirmation {
			if state.confirmations == nil {
				state.confirmations = map[string]uint64{}
			}
			state.confirmations[chosen] = v.Entries[chosen].ConfirmationFlow
		}
	}
	return chosen
}

func evidenceScope(e Entry, q Scope) (source, host bool, factor float64) {
	source = e.SourceIP != "" && e.SourceIP == q.SourceIP
	host = len(e.Hosts) == 1 && strings.EqualFold(strings.TrimSuffix(e.Hosts[0], "."), strings.TrimSuffix(q.Host, "."))
	factor = 1
	if e.EvidenceKind == "unclassified_sustained" || e.EvidenceKind == "unclassified_distinct_flows" {
		switch {
		case source && host:
		case host:
			factor = .75
		case source:
			factor = .5
		default:
			factor = 0
		}
	}
	return
}

func (s *Store) requestRevoked(e Entry, chains []string, q Scope, now time.Time) bool {
	for _, r := range s.revocations {
		if len(r.Chains) != 0 && !slices.Equal(chains, r.Chains) {
			continue
		}
		if q.SourceIP != r.SourceIP || q.Host != r.Destination || q.Network != r.Network || q.AddressFamily != r.AddressFamily {
			continue
		}
		if !slices.Contains(chains, r.Node) || !slices.Contains(chains, r.Group) {
			continue
		}
		if e.EvidenceStart.Before(r.At) || now.Before(r.Until) {
			return true
		}
	}
	return false
}

func (v Selection) PreferredEvidence(node string) *PreferredEvidence {
	e, ok := v.Entries[node]
	if !ok {
		return nil
	}
	source, host, factor := evidenceScope(e.Entry, v.scope)
	kind := e.EvidenceKind
	if kind == "" {
		kind = "legacy"
	}
	return &PreferredEvidence{EntryID: e.ID, Kind: kind, SameSource: source, SameHost: host, ScopeFactor: factor, EffectivePoints: v.Bonus(node)}
}

// 按请求缩放额外加分，保留原始证据用于撤销与对照。
func (v Selection) Bonus(node string) float64 {
	points := v.Entries[node].EffectivePoints
	if v.RequestPolicyVersion != "" {
		points *= v.RequestFactor
	}
	return points
}

func (v Selection) Receipt(node, reason string, now time.Time) Decision {
	e := v.Entries[node]
	return Decision{SchemaVersion: 1, Event: "external_reward_selected", At: now, CoreVersion: v.scope.CoreVersion, RuntimeID: v.scope.RuntimeID, ConfigurationID: v.scope.ConfigurationID, Revision: v.Revision, EntryID: e.ID, SourceIP: v.scope.SourceIP, Destination: v.scope.Host, Network: v.scope.Network, Chains: append([]string{node}, v.scope.Chains...), RequestPolicyVersion: v.RequestPolicyVersion, RequestPurpose: v.RequestPurpose, RequestFactor: v.RequestFactor, EffectivePoints: v.Bonus(node), Eligibility: e.Eligibility, Applied: reason == "relative_advantage", WinnerRecheck: reason, SelectionComparison: v.Comparison}
}

// Current rejects choices invalidated between selection and use.
func (s *Store) Current(v Selection, node string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policyDisabled || v.scope.Identity != s.identity || v.Revision != s.snapshot.Revision ||
		now.Before(s.snapshot.AsOf) || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return false
	}
	if entry, ok := v.Entries[node]; ok {
		proof := s.evaluate(entry.Entry, now)
		return proof.Eligibility == "eligible" && !s.requestRevoked(entry.Entry, append([]string{node}, v.scope.Chains...), v.scope, now)
	}
	return true
}

// ResolvedChain verifies the terminal adapter and reconstructs the chain
// which outer groups will append after Smart returns.
func (v Selection) ResolvedChain(node string, inner C.Chain, group string) (C.Chain, bool) {
	if len(inner) != 1 || inner[0] != node || len(v.scope.Chains) == 0 || v.scope.Chains[0] != group {
		return nil, false
	}
	return append(append(C.Chain(nil), inner...), v.scope.Chains...), true
}
