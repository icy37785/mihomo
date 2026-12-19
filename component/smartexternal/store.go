package smartexternal

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"golang.org/x/exp/slices"
)

var Default = NewStore()

// Snapshots are atomically replaced. Relative decisions are ephemeral.
type Store struct {
	udpHistory     map[udpTrialKey]udpTrialHistory
	udpOrder       uint64
	tcpHistory     map[tcpTrialKey]*tcpTrialHistory
	proofs         proofHistory
	feedbackEpoch  uint64
	mu             sync.Mutex
	policyDisabled bool
	identity       Identity
	snapshot       Snapshot
	revocations    []Revocation
	observed       uint64
	routes         map[string][]Entry
	scoped         map[scopedKey]map[string]evidenceBuckets
	trials         map[string]*trialState
}

func NewStore() *Store {
	return &Store{policyDisabled: true, identity: Identity{RuntimeID: utils.NewUUIDV4().String(), ConfigurationID: utils.NewUUIDV4().String(), CoreVersion: C.Version}}
}
func (s *Store) Identity() Identity { s.mu.Lock(); defer s.mu.Unlock(); return s.identity }
func (s *Store) ResetConfiguration() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.identity.ConfigurationID = utils.NewUUIDV4().String()
	s.snapshot = Snapshot{}
	s.revocations = nil
	s.observed = 0
	s.routes = nil
	s.scoped = nil
	s.resetFeedback()
}

func (s *Store) resetFeedback() {
	s.feedbackEpoch++
	s.trials = make(map[string]*trialState)
	s.proofs = proofHistory{}
	s.tcpHistory = nil
}

func (s *Store) Replace(in Snapshot, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if in.SchemaVersion != SchemaVersion || !((in.Model == Model && in.Mode == "observe") || (in.Model == RelativeModel && in.Mode == "apply")) {
		return errors.New("unsupported external reward model or mode")
	}
	if err := in.RequestPolicy.validate(in.Mode); err != nil {
		return err
	}
	if in.Identity != s.identity {
		return errors.New("external reward runtime or configuration identity changed")
	}
	if in.BaseRevision != s.snapshot.Revision || in.Revision != in.BaseRevision+1 {
		return errors.New("external reward revision conflict")
	}
	if in.AsOf.IsZero() || in.AsOf.After(now) {
		return errors.New("external reward calculation time is missing or in the future")
	}
	ids := map[string]bool{}
	scopes := map[string]bool{}
	proofs := map[string]bool{}
	for _, e := range in.Entries {
		if e.ProofID != "" {
			if _, err := hex.DecodeString(e.ProofID); err != nil || e.EvidenceKind == "" || len(e.ProofID) != 64 || strings.ToLower(e.ProofID) != e.ProofID || proofs[e.ProofID] {
				return errors.New("invalid or duplicate external bandwidth proof ID")
			}
			proofs[e.ProofID] = true
		}
		switch e.EvidenceKind {
		case "": // 旧发布端与中性条目。
		case "known_bandwidth", "unclassified_sustained", "unclassified_distinct_flows":
			if in.Mode != "apply" || in.RequestPolicy == nil {
				return errors.New("scoped bandwidth evidence requires an apply request policy")
			}
		default:
			return errors.New("unsupported bandwidth evidence kind")
		}
		ip, err := netip.ParseAddr(e.SourceIP)
		if err != nil || ip.Unmap().String() != e.SourceIP || e.ID == "" || e.Service == "" || len(e.Hosts) != 1 || len(e.Chains) == 0 || e.Network != "tcp" && e.Network != "udp" || e.AddressFamily != "ipv4" && e.AddressFamily != "ipv6" && e.AddressFamily != "unknown" {
			return errors.New("external reward lacks an exact source, target, protocol, address family or full chain")
		}
		if e.Hosts[0] == "" || strings.ContainsAny(e.Hosts[0], "/*? []") {
			return errors.New("external reward requires one exact observed host")
		}
		for _, hop := range e.Chains {
			if hop == "" || strings.EqualFold(hop, "DIRECT") || strings.EqualFold(hop, "REJECT") {
				return errors.New("direct or incomplete chains cannot receive Smart proxy rewards")
			}
		}
		scope, _ := json.Marshal([]any{e.SourceIP, e.Network, e.AddressFamily, e.Chains, e.Hosts})
		if ids[e.ID] || scopes[string(scope)] {
			return errors.New("duplicate external reward identity or request scope")
		}
		ids[e.ID] = true
		scopes[string(scope)] = true
		if e.EvidenceStart.IsZero() || e.EvidenceAt.Before(e.EvidenceStart) || e.EvidenceAt.After(in.AsOf) || !e.ExpiresAt.Equal(e.EvidenceAt.Add(Lifetime)) {
			return errors.New("external reward proof times or expiry are inconsistent")
		}
		if !finite(e.Points) || !finite(e.RawPoints) || !finite(e.BurstRate) || e.Points < 0 || e.RawPoints < 0 || e.BurstRate < 0 || e.SustainedRate != nil && (!finite(*e.SustainedRate) || *e.SustainedRate < 0) {
			return errors.New("external reward values must be finite nonnegative numbers")
		}
		if in.Mode == "apply" && (e.RawPoints >= 1 || len(e.Chains) < 2) {
			return errors.New("relative reward requires a bounded advantage and a terminal route")
		}
		want := e.RawPoints * math.Exp2(-in.AsOf.Sub(e.EvidenceAt).Seconds()/HalfLife.Seconds())
		if math.Abs(e.Points-want) > math.Max(1, want)*1e-12 {
			return fmt.Errorf("external reward points do not match declared evidence age")
		}
	}
	// Own the immutable snapshot: HTTP input and test callers cannot mutate it.
	data, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var owned Snapshot
	if err = json.Unmarshal(data, &owned); err != nil {
		return err
	}
	if owned.Mode != "apply" {
		s.resetFeedback()
	}
	s.snapshot = owned
	s.indexRoutes(now)
	return nil
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func (s *Store) evaluate(e Entry, now time.Time) EvaluatedEntry {
	out := EvaluatedEntry{Entry: e, Eligibility: "eligible", EffectivePoints: Effective(e, s.snapshot.AsOf, now)}
	if now.Before(s.snapshot.AsOf) {
		out.Eligibility = "clock_unknown"
	} else if !now.Before(e.ExpiresAt) {
		out.Eligibility = "expired"
	}
	for _, r := range s.revocations {
		if Invalidated(e, r, now) {
			out.Eligibility = "awaiting_revalidation"
			out.EffectivePoints = 0
		}
	}
	return out
}
func (s *Store) prune(now time.Time) {
	kept := s.revocations[:0]
	for _, r := range s.revocations {
		if now.Before(r.At.Add(Lifetime)) || now.Before(r.Until) {
			kept = append(kept, r)
		}
	}
	s.revocations = kept
}
func (s *Store) Status(now time.Time) Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(now)
	out := Status{SchemaVersion: SchemaVersion, Model: Model, Mode: "observe", Identity: s.identity, Revision: s.snapshot.Revision, AsOf: s.snapshot.AsOf, EvaluatedAt: now, Entries: []EvaluatedEntry{}, Revocations: append([]Revocation{}, s.revocations...), ObservedMatches: s.observed}
	out.SupportsProofID = true
	out.SupportsEvidenceScope = true
	out.SupportsRequestPolicy = true
	if p := s.snapshot.RequestPolicy; p != nil {
		out.RequestPolicyVersion = p.Version
	}
	out.SupportedModels = []string{Model, RelativeModel}
	out.SnapshotMode = s.snapshot.Mode
	if out.SnapshotMode == "" {
		out.SnapshotMode = "none"
	}
	out.Applied = !s.policyDisabled
	if s.snapshot.Mode == "apply" || (s.snapshot.Revision == 0 && out.Applied) {
		out.Model = RelativeModel
		out.Mode = "apply"
	}
	for _, e := range s.snapshot.Entries {
		out.Entries = append(out.Entries, s.evaluate(e, now))
	}
	// A returned value must not expose the immutable snapshot's slice storage.
	raw, _ := json.Marshal(out)
	var owned Status
	_ = json.Unmarshal(raw, &owned)
	return owned
}
func (s *Store) Revoke(identity Identity, r Revocation) {
	if r.SourceIP == "" || r.Destination == "" || r.Group == "" || r.Node == "" || r.At.IsZero() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if identity != s.identity {
		return
	}
	s.prune(r.At)
	r.Chains = append([]string(nil), r.Chains...)
	for i, old := range s.revocations {
		if old.FlowID == r.FlowID && old.SourceIP == r.SourceIP && old.Destination == r.Destination && old.Group == r.Group && old.Node == r.Node && old.Network == r.Network && old.AddressFamily == r.AddressFamily && slices.Equal(old.Chains, r.Chains) {
			if !r.At.Before(old.At) {
				s.revocations[i] = r
				emitRevocation(s.identity, r, "external_reward_revoked", r.At)
			}
			return
		}
	}
	s.revocations = append(s.revocations, r)
	emitRevocation(s.identity, r, "external_reward_revoked", r.At)
}
func (s *Store) Release(identity Identity, flowID string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if identity != s.identity || flowID == "" {
		return
	}
	for i := range s.revocations {
		if s.revocations[i].FlowID == flowID {
			s.revocations[i].Until = now
			emitRevocation(s.identity, s.revocations[i], "external_reward_revalidated", now)
		}
	}
}

type Scope struct {
	Identity
	SourceIP, Host, Network, AddressFamily string
	Chains                                 []string
}
type Decision struct {
	CandidateAudit       map[string]int       `json:"candidate_audit,omitempty"`
	RequestID            string               `json:"request_id,omitempty"`
	Attempt              int                  `json:"attempt,omitempty"`
	RequestPolicyVersion string               `json:"request_policy_version,omitempty"`
	RequestPurpose       string               `json:"request_purpose,omitempty"`
	RequestFactor        float64              `json:"request_factor,omitempty"`
	FlowID               string               `json:"flow_id,omitempty"`
	SelectionComparison  *SelectionComparison `json:"selection_comparison,omitempty"`
	SchemaVersion        int                  `json:"schema_version"`
	Event                string               `json:"event"`
	At                   time.Time            `json:"at"`
	CoreVersion          string               `json:"core_version"`
	RuntimeID            string               `json:"runtime_id"`
	ConfigurationID      string               `json:"configuration_id"`
	Revision             uint64               `json:"revision"`
	EntryID              string               `json:"entry_id"`
	SourceIP             string               `json:"source_ip"`
	Destination          string               `json:"destination"`
	Network              string               `json:"network"`
	Chains               []string             `json:"chains"`
	EffectivePoints      float64              `json:"effective_points"`
	Eligibility          string               `json:"eligibility"`
	Applied              bool                 `json:"applied"`
	WinnerRecheck        string               `json:"winner_recheck"`
}

func (s *Store) Observe(scope Scope, now time.Time) *Decision {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope.Identity != s.identity {
		return nil
	}
	for _, e := range s.snapshot.Entries {
		if e.SourceIP != scope.SourceIP || e.Network != scope.Network || e.AddressFamily != scope.AddressFamily || !slices.Equal(e.Chains, scope.Chains) || !slices.Contains(e.Hosts, scope.Host) {
			continue
		}
		v := s.evaluate(e, now)
		s.observed++
		tracking := "not_executed_observe_mode"
		if !s.policyDisabled && s.snapshot.Mode == "apply" {
			tracking = "tracker_sample_only"
		}
		return &Decision{SchemaVersion: 1, Event: "external_reward_observed", At: now, CoreVersion: s.identity.CoreVersion, RuntimeID: s.identity.RuntimeID, ConfigurationID: s.identity.ConfigurationID, Revision: s.snapshot.Revision, EntryID: e.ID, SourceIP: scope.SourceIP, Destination: scope.Host, Network: scope.Network, Chains: append([]string{}, scope.Chains...), EffectivePoints: v.EffectivePoints, Eligibility: v.Eligibility, WinnerRecheck: tracking}
	}
	return nil
}

func emitRevocation(identity Identity, r Revocation, event string, now time.Time) {
	wire := struct {
		Identity
		SchemaVersion int        `json:"schema_version"`
		Event         string     `json:"event"`
		At            time.Time  `json:"at"`
		Applied       bool       `json:"applied"`
		Revocation    Revocation `json:"revocation"`
	}{Identity: identity, SchemaVersion: 1, Event: event, At: now, Revocation: r}
	if data, err := json.Marshal(wire); err == nil {
		log.Debugln("[SmartExternalReward] %s", data)
	}
}
