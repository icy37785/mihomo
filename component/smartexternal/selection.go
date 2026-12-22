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
	mu       sync.Mutex
	seen     map[string]bool
	smart    bool
	excluded map[string]map[string]bool
}

// Tunnel retries and UDP cooldown reselections reuse the same request budget.
func WithRequest(ctx context.Context) context.Context {
	if ctx.Value(requestKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, requestKey{}, &requestScopes{})
}

// A request can cross selectors, backups and retry attempts before the
// tunnel knows whether a Smart group participated.
func MarkSmart(ctx context.Context) {
	if r, _ := ctx.Value(requestKey{}).(*requestScopes); r != nil {
		r.mu.Lock()
		r.smart = true
		r.mu.Unlock()
	}
}
func UsedSmart(ctx context.Context) bool {
	r, _ := ctx.Value(requestKey{}).(*requestScopes)
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.smart
}

// SetRetryExclusions publishes an immutable set for this tunnel request only.
func SetRetryExclusions(ctx context.Context, group string, ids map[string]bool) bool {
	r, _ := ctx.Value(requestKey{}).(*requestScopes)
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.excluded == nil {
		r.excluded = make(map[string]map[string]bool)
	}
	r.excluded[group] = ids
	return true
}
func RetryExclusions(ctx context.Context, group string) map[string]bool {
	r, _ := ctx.Value(requestKey{}).(*requestScopes)
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.excluded[group]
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

// Trial rotation belongs to the group, independent of proof expiry.
const rotationLifetime = 5 * time.Minute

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
		if s.snapshot.Mode != "apply" || !now.Before(state.lastUsed.Add(rotationLifetime)) {
			delete(s.trials, key)
		}
	}
}

type Selection struct {
	epoch, udpOrder      uint64
	hostKey              string
	beforeRepeat         map[string]EvaluatedEntry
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
	v := Selection{epoch: s.feedbackEpoch, hostKey: normalizeHost(q.Host), scope: q, Revision: s.snapshot.Revision}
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
	s.scheduleTrial(&v, now, interval)
	s.proofs.expire(now)
	s.considerScoped(&v, q, now)
	return v
}

// Determine trial status before applying delivery-based discounts.
func (s *Store) scheduleTrial(v *Selection, now time.Time, interval func(string) uint64) {
	q, policy := v.scope, s.snapshot.RequestPolicy
	state := s.trials[v.serviceKey]
	if state == nil && len(s.trials) >= 8192 {
		return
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
					return
				}
				guard = &trialState{tried: map[string]uint64{}}
				s.trials[k] = guard
			}
		}
		guard.lastUsed = now
		if q.Network == "udp" {
			s.udpOrder++
			v.udpOrder = s.udpOrder
		}
		guard.trialSequence++
		v.trialScope, v.trialSequence = guard, guard.trialSequence
	}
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

// 桶内按原始分数降序。范围与复用折扣可能改变同一出口的最佳证据。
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
				source, matched, factor := evidenceScope(*e, q, v.RequestPurpose)
				raw := proof.EffectivePoints
				proof.EffectivePoints *= factor
				s.applyReuse(v, &proof, source, matched)
				if chosen.ID == "" || evidencePrecedes(proof, chosen) {
					chosen = proof
				}
				if chosen.EffectivePoints >= raw {
					break
				}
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
	return s.ChallengerWithEndpoints(v, ordered, incumbent, now, nil).Name
}

type TrialChoice struct {
	Name                   string
	BeforeDeprioritization string
	Deferred               int
}

type trialCandidate struct {
	name                  string
	last                  uint64
	sampled, confirmation bool
}

func (c trialCandidate) precedes(other trialCandidate) bool {
	if other.name == "" {
		return true
	}
	if c.confirmation != other.confirmation {
		return c.confirmation
	}
	if c.last != other.last {
		return c.last < other.last
	}
	return !c.sampled && other.sampled
}

// A delayed candidate is still usable if every eligible alternative is delayed.
// Within each tier the normal confirmation and rotation rules apply.
func (s *Store) ChallengerWithEndpoints(v Selection, ordered []string, incumbent string, now time.Time, endpoints map[string]string) TrialChoice {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.trials[v.serviceKey]
	groupKey := trialGroupKey(v.scope)
	if s.policyDisabled || !v.Trial || state == nil || v.trialScope == nil || s.trials[groupKey] != v.trialScope || v.Revision != s.snapshot.Revision || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return TrialChoice{}
	}
	// Compare both orders under one lock. Only the actual reservation can
	// consume a confirmation or advance the rotation.
	var baseline, available trialCandidate
	deferred := 0
	for _, name := range ordered {
		e, sampled := v.Entries[name]
		if name == incumbent || now.Before(v.trialScope.dialResults[name].avoidUntil) || (sampled && e.Eligibility != "eligible") {
			continue
		}
		c := trialCandidate{name: name, last: state.tried[name], sampled: sampled, confirmation: sampled && e.ConfirmationFlow > state.confirmations[name]}
		if c.precedes(baseline) {
			baseline = c
		}
		if v.udpOrder != 0 && s.udpHistory[udpTrialKey{groupKey, endpoints[name]}].delayed(now) {
			deferred++
		} else if c.precedes(available) {
			available = c
		}
	}
	if available.name == "" {
		available = baseline
		deferred = 0
	}
	chosen := available.name
	if chosen != "" {
		state.tried[chosen] = state.requests
		if available.confirmation {
			if state.confirmations == nil {
				state.confirmations = map[string]uint64{}
			}
			state.confirmations[chosen] = v.Entries[chosen].ConfirmationFlow
		}
	}
	return TrialChoice{Name: chosen, BeforeDeprioritization: baseline.name, Deferred: deferred}
}

func evidenceScope(e Entry, q Scope, purpose string) (source, host bool, factor float64) {
	source = e.SourceIP != "" && e.SourceIP == q.SourceIP
	host = len(e.Hosts) == 1 && strings.EqualFold(strings.TrimSuffix(e.Hosts[0], "."), strings.TrimSuffix(q.Host, "."))
	factor = 1
	if e.EvidenceKind == "known_bandwidth" && purpose == "general" && q.SourceIP != "" && q.Host != "" && !source && !host {
		factor = .25
	}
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
	return v.evidence(e, v.Bonus(node))
}
func (v Selection) evidence(e EvaluatedEntry, points float64) *PreferredEvidence {
	source, host, factor := evidenceScope(e.Entry, v.scope, v.RequestPurpose)
	kind := e.EvidenceKind
	if kind == "" {
		kind = "legacy"
	}
	return &PreferredEvidence{EntryID: e.ID, Kind: kind, SameSource: source, SameHost: host, ScopeFactor: factor, EffectivePoints: points, Reuse: e.reuse}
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
