package smartexternal

import (
	"time"
)

const (
	proofReuseWindow = 30 * time.Second
	proofReuseLimit  = 4096
)

type proofDestination struct{ proof, source, host, purpose string }
type proofDelivery struct {
	key proofDestination
	at  time.Time
}

// The queue bounds both counters even when a client sends a stream of unique
// hosts. On overflow, forget the oldest delivery (under-count conservatively).
// Accessed only under Store.mu.
type proofHistory struct {
	ring         []proofDelivery
	head, size   int
	total        map[string]int
	destinations map[proofDestination]int
}

func (h *proofHistory) expire(now time.Time) {
	for h.size > 0 && !now.Before(h.ring[h.head].at.Add(proofReuseWindow)) {
		h.pop()
	}
}

func (h *proofHistory) pop() {
	k := h.ring[h.head].key
	h.total[k.proof]--
	if h.total[k.proof] == 0 {
		delete(h.total, k.proof)
	}
	h.destinations[k]--
	if h.destinations[k] == 0 {
		delete(h.destinations, k)
	}
	h.ring[h.head] = proofDelivery{}
	h.head = (h.head + 1) % proofReuseLimit
	h.size--
}

func (h *proofHistory) record(k proofDestination, now time.Time) {
	if h.ring == nil {
		h.ring = make([]proofDelivery, proofReuseLimit)
		h.total = make(map[string]int)
		h.destinations = make(map[proofDestination]int)
	}
	h.expire(now)
	if h.size == proofReuseLimit {
		h.pop()
	}
	h.ring[(h.head+h.size)%proofReuseLimit] = proofDelivery{k, now}
	h.size++
	h.total[k.proof]++
	h.destinations[k]++
}

func (v Selection) destination(id string) proofDestination {
	return proofDestination{id, v.scope.SourceIP, v.hostKey, v.RequestPurpose}
}

func (s *Store) applyReuse(v *Selection, proof *EvaluatedEntry, sameSource, sameHost bool) {
	if v.Trial || proof.ProofID == "" || proof.EffectivePoints <= 0 {
		return
	}
	key := v.destination(proof.ProofID)
	h := &s.proofs
	proof.reuse = &ProofReuse{ProofID: key.proof, Uses: h.total[key.proof], DestinationUses: h.destinations[key], Factor: 1}
	if key.purpose != "general" || !sameSource || sameHost || key.host == "" ||
		(proof.EvidenceKind != "unclassified_sustained" && proof.EvidenceKind != "unclassified_distinct_flows") ||
		proof.reuse.DestinationUses < 3 {
		return
	}
	proof.reuse.Factor = .5
	// Retain only the best discounted alternative per exit for the shadow
	// comparison. A different proof can win the same exit after discounting.
	if v.beforeRepeat == nil {
		v.beforeRepeat = map[string]EvaluatedEntry{}
	}
	node := proof.Chains[0]
	if prev, ok := v.beforeRepeat[node]; !ok || evidencePrecedes(*proof, prev) {
		v.beforeRepeat[node] = *proof
	}
	proof.EffectivePoints *= proof.reuse.Factor
}

// Count the original preference after channel delivery, including successful
// fallbacks. A lookup, native handoff, trial or undelivered request costs no use.
func (s *Store) RecordProofUse(v Selection, preferred string, now time.Time) {
	e := v.Entries[preferred]
	if v.Trial || e.reuse == nil || v.Bonus(preferred) <= 0 || !now.Before(e.ExpiresAt) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policyDisabled || v.epoch != s.feedbackEpoch || s.identity != v.scope.Identity || s.snapshot.Mode != "apply" ||
		!now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return
	}
	s.proofs.record(v.destination(e.ProofID), now)
}

func (v Selection) BeforeRepeatBonus(node string) float64 {
	if p, ok := v.beforeRepeat[node]; ok && evidencePrecedes(p, v.Entries[node]) {
		return p.EffectivePoints * v.RequestFactor
	}
	return v.Bonus(node)
}

// Report the suppressed proof with its actual, discounted points. This is
// distinct from the preferred dial's evidence, including for native handoffs.
func (v Selection) DisplacedEvidence(before, after string) *PreferredEvidence {
	p, ok := v.beforeRepeat[before]
	if !ok || !evidencePrecedes(p, v.Entries[before]) || (before == after && p.ID == v.Entries[after].ID) {
		return nil
	}
	return v.evidence(p, p.EffectivePoints*p.reuse.Factor*v.RequestFactor)
}
