package smartexternal

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func proofStore(t *testing.T, kind string) (*Store, Snapshot, Scope) {
	t.Helper()
	s := NewStore()
	s.policyDisabled = false
	now := time.Now()
	p := rewardFixture(s, now)
	p.Mode, p.Model = "apply", RelativeModel
	p.RequestPolicy = &RequestPolicy{Version: RequestPolicyVersion, DefaultFactor: .5, Rules: []RequestRule{
		{Host: "video.example", Match: "exact", Purpose: "media", Factor: 1},
		{Host: "download.example", Match: "exact", Purpose: "download", Factor: 1},
	}}
	e := &p.Entries[0]
	e.RawPoints, e.Points, e.EvidenceKind, e.ProofID = .8, .8, kind, strings.Repeat("a", 64)
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	if st := s.Status(now); !st.SupportsProofID || st.Entries[0].ProofID != e.ProofID {
		t.Fatal("proof identity not negotiated")
	}
	q := Scope{AddressFamily: "ipv4", Identity: p.Identity, SourceIP: e.SourceIP, Host: "asset.example", Network: "tcp", Chains: []string{"smart"}}
	return s, p, q
}

func TestExternalRewardsProofReuse(t *testing.T) {
	for _, kind := range []string{"unclassified_sustained", "unclassified_distinct_flows"} {
		s, p, q := proofStore(t, kind)
		now := p.AsOf
		ctx := context.Background()
		for i := 0; i < 3; i++ {
			v := s.Selection(ctx, q, now)
			evidence := v.PreferredEvidence("exit")
			if evidence == nil || evidence.Reuse == nil || evidence.Reuse.Uses != i || evidence.Reuse.DestinationUses != i || evidence.Reuse.Factor != 1 || v.Bonus("exit") != .2 {
				t.Fatalf("initial use %d: %+v", i, evidence)
			}
			s.RecordProofUse(v, "exit", now)
		}
		p.Revision, p.BaseRevision = 2, 1
		if err := s.Replace(p, now); err != nil {
			t.Fatal(err)
		}
		q.Host = "ASSET.example."
		v := s.Selection(ctx, q, now)
		e := v.PreferredEvidence("exit")
		if e.Reuse.Uses != 3 || e.Reuse.DestinationUses != 3 || e.Reuse.Factor != .5 || e.ScopeFactor != .5 || e.EffectivePoints != .1 || v.BeforeRepeatBonus("exit") != .2 ||
			v.DisplacedEvidence("exit", "exit") != nil || v.DisplacedEvidence("exit", "other").EffectivePoints != .1 {
			t.Fatalf("repeat lost: %+v", e)
		}
		for _, tc := range []struct {
			host   string
			points float64
		}{
			{"new.example", .2}, {"www.figma.com", .4}, {"video.example", .4}, {"download.example", .4},
		} {
			other := q
			other.Host = tc.host
			e := s.Selection(ctx, other, now).PreferredEvidence("exit")
			if e.Reuse.Uses != 3 || e.Reuse.DestinationUses != 0 || e.Reuse.Factor != 1 || e.EffectivePoints != tc.points {
				t.Fatalf("%s: %+v", tc.host, e)
			}
		}
		if e := s.Selection(ctx, q, now.Add(30*time.Second-time.Nanosecond)).PreferredEvidence("exit"); e.Reuse.Factor != .5 {
			t.Fatal("expired early")
		}
		trial := s.Selection(ctx, q, now.Add(30*time.Second-time.Nanosecond))
		if !trial.Trial || trial.Bonus("exit") != Effective(p.Entries[0], now, now.Add(30*time.Second-time.Nanosecond))*.25 || trial.PreferredEvidence("exit").Reuse != nil {
			t.Fatal("trial changed")
		}
		s.RecordProofUse(trial, "exit", now.Add(30*time.Second-time.Nanosecond))
		if e := s.Selection(ctx, q, now.Add(30*time.Second)).PreferredEvidence("exit"); e.Reuse.Uses != 0 || e.Reuse.Factor != 1 {
			t.Fatal("lookup, trial or expired use counted")
		}
	}
}

func TestExternalRewardsProofSwitchAndIsolation(t *testing.T) {
	s, p, q := proofStore(t, "unclassified_sustained")
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		s.RecordProofUse(s.Selection(ctx, q, p.AsOf), "exit", p.AsOf)
	}
	other := p.Entries[0]
	other.ID, other.Hosts, other.EvidenceKind, other.ProofID = "other", []string{q.Host}, "known_bandwidth", strings.Repeat("b", 64)
	other.Points, other.RawPoints = .3, .3
	p.Entries = append(p.Entries, other)
	p.Revision, p.BaseRevision = 2, 1
	if err := s.Replace(p, p.AsOf); err != nil {
		t.Fatal(err)
	}
	v := s.Selection(ctx, q, p.AsOf)
	d := v.DisplacedEvidence("exit", "exit")
	if v.Bonus("exit") != .15 || v.BeforeRepeatBonus("exit") != .2 || v.PreferredEvidence("exit").EntryID != "other" || d == nil || d.EntryID != "proof" || d.Reuse.DestinationUses != 3 {
		t.Fatalf("proof switch lost: %+v", d)
	}
	p.Revision, p.BaseRevision = 3, 2
	for _, id := range []string{"too short", strings.Repeat("X", 64), other.ProofID} {
		p.Entries[0].ProofID = id
		if err := s.Replace(p, p.AsOf); err == nil || s.Status(p.AsOf).Revision != 2 {
			t.Fatal("invalid proof accepted")
		}
	}
	p.Entries = p.Entries[:1]
	p.Entries[0].ProofID = strings.Repeat("c", 64)
	if err := s.Replace(p, p.AsOf); err != nil {
		t.Fatal(err)
	}
	v = s.Selection(ctx, q, p.AsOf)
	if v.Bonus("exit") != .2 || v.PreferredEvidence("exit").Reuse.Uses != 0 {
		t.Fatal("new proof inherited profile counts")
	}
	s.ResetConfiguration()
	s.RecordProofUse(v, "exit", p.AsOf)
	if s.proofs.size != 0 {
		t.Fatal("old callback repopulated new config")
	}
	p.Identity, p.Revision, p.BaseRevision = s.Identity(), 1, 0
	p.Entries[0].ProofID = ""
	q.Identity = p.Identity
	if err := s.Replace(p, p.AsOf); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		v := s.Selection(ctx, q, p.AsOf)
		s.RecordProofUse(v, "exit", p.AsOf)
		if v.Bonus("exit") != .2 || v.PreferredEvidence("exit").Reuse != nil {
			t.Fatal("legacy entry gained reuse state")
		}
	}
}

func TestExternalRewardsProofBoundAndConcurrentDelivery(t *testing.T) {
	s, p, q := proofStore(t, "known_bandwidth")
	now := p.AsOf
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.RecordProofUse(s.Selection(context.Background(), q, now), "exit", now)
		}()
	}
	wg.Wait()
	e := s.Selection(context.Background(), q, now).PreferredEvidence("exit")
	if e.Reuse.Uses != 29 || e.Reuse.Factor != 1 || e.EffectivePoints != .4 {
		t.Fatalf("unexpected ordinary count: %+v", e)
	}
	var h proofHistory
	for i := 0; i < proofReuseLimit+7; i++ {
		h.record(proofDestination{proof: strconv.Itoa(i)}, now)
	}
	if h.size != proofReuseLimit || len(h.total) != h.size || len(h.destinations) != h.size || h.total["6"] != 0 || h.total["7"] != 1 {
		t.Fatal("unbounded history")
	}
	h.expire(now.Add(30 * time.Second))
	if h.size+len(h.total)+len(h.destinations) != 0 {
		t.Fatal("stale counter")
	}
}

func TestExternalRewardsAdaptiveTCPTrial(t *testing.T) {
	for _, tc := range []struct {
		n, lost int
		cap     int64
	}{
		{7, 7, 2000}, {8, 3, 2000}, {8, 4, 1750}, {8, 5, 1500}, {10, 4, 1750}, {10, 6, 1500},
	} {
		s, p := newTrialDialStore(t)
		q := Scope{AddressFamily: "ipv4", Identity: p.Identity, Host: "trial.example", Network: "tcp", Chains: []string{"smart"}}
		now := p.AsOf
		next := func() Selection { return reserveTrialDial(t, s, q, now, "challenger") }
		record := func(v Selection, reason string, half time.Duration) *TCPTrialWait {
			plan := s.PlanTCPTrial(v, "challenger", now)
			if plan == nil {
				t.Fatal("missing schedule")
			}
			delay := plan.Limit(half)
			if delay > half || delay.Milliseconds() != plan.HeadStartMS {
				t.Fatal("deadline changed")
			}
			s.RecordTCPTrial(v, "challenger", plan, reason, now)
			return plan
		}
		// Overlapping requests all start before their first result. This also
		// exercises the exact 4/10 and 6/10 boundaries without adaptive feedback.
		pending := make([]Selection, tc.n)
		plans := make([]*TCPTrialWait, tc.n)
		for i := range pending {
			pending[i] = next()
			plans[i] = s.PlanTCPTrial(pending[i], "challenger", now)
			if plans[i].Limit(4*time.Second) != 2*time.Second {
				t.Fatal("cold start changed")
			}
		}
		for i, v := range pending {
			reason := ""
			if i >= tc.n-tc.lost {
				reason = "preferred_race_lost"
			}
			s.RecordTCPTrial(v, "challenger", plans[i], reason, now)
		}
		for _, reason := range []string{"preferred_error", "preferred_attempt_timeout", "preferred_canceled", "preferred_request_error"} {
			record(next(), reason, 4*time.Second)
		}
		if p := record(next(), "preferred_race_lost", 900*time.Millisecond); p.HeadStartMS != 900 {
			t.Fatal("short deadline ignored")
		}
		v := next()
		plan := s.PlanTCPTrial(v, "challenger", now)
		if plan.Samples != tc.n || plan.RaceLosses != tc.lost || plan.CapMS != tc.cap || plan.Recheck {
			t.Fatalf("%+v: %+v", tc, plan)
		}
		if got := s.PlanTCPTrial(v, "different", now); got.Samples != 0 {
			t.Fatal("node leaked")
		}
		other := q
		other.Chains = []string{"other"}
		if got := s.PlanTCPTrial(reserveTrialDial(t, s, other, now, "challenger"), "challenger", now); got.Samples != 0 {
			t.Fatal("group leaked")
		}
		other.Network = "udp"
		if got := s.PlanTCPTrial(reserveTrialDial(t, s, other, now, "challenger"), "challenger", now); got != nil {
			t.Fatal("UDP affected")
		}
		if tc.cap != 2000 {
			for i := 0; i < 3; i++ {
				if x := record(next(), "preferred_race_lost", 4*time.Second); x.CapMS != tc.cap || x.Samples != tc.n {
					t.Fatal("shorter result contaminated baseline")
				}
			}
			if x := record(next(), "", 4*time.Second); !x.Recheck || x.CapMS != 2000 {
				t.Fatal("no full-budget recheck")
			}
			if x := s.PlanTCPTrial(next(), "challenger", now); x.Samples != tc.n+1 || x.Recheck {
				t.Fatal("recheck did not update history")
			}
		}
		s.ResetConfiguration()
		s.RecordTCPTrial(v, "challenger", plan, "", now)
		if len(s.tcpHistory) > 0 || s.PlanTCPTrial(v, "challenger", now) != nil {
			t.Fatal("configuration leaked")
		}
	}
}

func TestExternalRewardsTCPHistoryBoundsAndExpiry(t *testing.T) {
	s, p := newTrialDialStore(t)
	q := Scope{AddressFamily: "ipv4", Identity: p.Identity, Host: "trial.example", Network: "tcp", Chains: []string{"smart"}}
	for i := 0; i < tcpTrialLimit+1; i++ {
		now := p.AsOf.Add(time.Duration(i) * time.Millisecond)
		v := reserveTrialDial(t, s, q, now, "challenger")
		name := strconv.Itoa(i)
		plan := s.PlanTCPTrial(v, name, now)
		plan.Limit(3 * time.Second)
		s.RecordTCPTrial(v, name, plan, "", now)
	}
	now := p.AsOf.Add(time.Second)
	v := reserveTrialDial(t, s, q, now, "challenger")
	if len(s.tcpHistory) != tcpTrialLimit || s.PlanTCPTrial(v, "0", now).Samples != 0 || s.PlanTCPTrial(v, "1", now).Samples != 1 {
		t.Fatal("history bound")
	}
	for i := 0; i < 20; i++ {
		v := reserveTrialDial(t, s, q, now, "challenger")
		plan := s.PlanTCPTrial(v, "challenger", now)
		plan.Limit(3 * time.Second)
		s.RecordTCPTrial(v, "challenger", plan, "", now)
	}
	if got := s.PlanTCPTrial(v, "challenger", now); got.Samples != 16 {
		t.Fatalf("history length: %+v", got)
	}
	p.AsOf, p.BaseRevision, p.Revision = now.Add(30*time.Minute), 1, 2
	if err := s.Replace(p, p.AsOf); err != nil {
		t.Fatal(err)
	}
	v = reserveTrialDial(t, s, q, p.AsOf, "challenger")
	if got := s.PlanTCPTrial(v, "challenger", p.AsOf); got.Samples != 0 || got.CapMS != 2000 {
		t.Fatal("stale baseline")
	}
}

func TestExternalRewardsFeedbackClearedOnPolicyChange(t *testing.T) {
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	defer C.SetHomeDir(home)
	s, p, q := proofStore(t, "unclassified_sustained")
	now := p.AsOf
	selection := s.Selection(context.Background(), q, now)
	s.RecordProofUse(selection, "exit", now)
	trial := reserveTrialDial(t, s, q, now, "challenger")
	plan := s.PlanTCPTrial(trial, "challenger", now)
	plan.Limit(4 * time.Second)
	s.RecordTCPTrial(trial, "challenger", plan, "preferred_race_lost", now)
	if s.proofs.size != 1 || len(s.tcpHistory) != 1 {
		t.Fatal("missing initial feedback")
	}
	for _, value := range []string{"false", "true"} {
		if err := os.WriteFile(C.Path.Resolve("smart-external-rewards-applied.json"), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ReloadPolicy(); err != nil {
			t.Fatal(err)
		}
	}
	s.RecordProofUse(selection, "exit", now)
	s.RecordTCPTrial(trial, "challenger", plan, "preferred_race_lost", now)
	if s.proofs.size != 0 || len(s.tcpHistory) != 0 || s.PlanTCPTrial(trial, "challenger", now) != nil {
		t.Fatal("late delivery survived opt-out")
	}
	fresh := s.Selection(context.Background(), q, now)
	s.RecordProofUse(fresh, "exit", now)
	if s.proofs.size != 1 {
		t.Fatal("fresh request could not record feedback after opt-in")
	}
}
func TestExternalRewardsGeneralBandwidthTransfer(t *testing.T) {
	now := time.Now()
	s := NewStore()
	s.policyDisabled = false
	p := rewardFixture(s, now)
	p.Mode, p.Model = "apply", RelativeModel
	p.RequestPolicy = &RequestPolicy{Version: RequestPolicyVersion, DefaultFactor: .5}
	for _, purpose := range []string{"download", "media", "communication", "latency"} {
		p.RequestPolicy.Rules = append(p.RequestPolicy.Rules, RequestRule{Host: purpose + ".test", Match: "exact", Purpose: purpose, Factor: 1})
	}
	e := &p.Entries[0]
	e.EvidenceKind, e.Points, e.RawPoints = "known_bandwidth", .4, .4
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	q := Scope{AddressFamily: "ipv4", Identity: p.Identity, Network: "tcp", Chains: []string{"smart"}, SourceIP: "192.0.2.99"}
	for _, rule := range p.RequestPolicy.Rules {
		q.Host = rule.Host
		v := s.Selection(context.Background(), q, now)
		if v.Bonus("exit") != .4 || v.PreferredEvidence("exit").ScopeFactor != 1 {
			t.Fatal(rule.Purpose)
		}
	}
	for _, pair := range [][2]string{{"", "other.test"}, {"192.0.2.99", ""}} {
		q.SourceIP, q.Host = pair[0], pair[1]
		if q.Host == "" {
			if _, _, factor := evidenceScope(*e, q, "general"); factor != 1 {
				t.Fatal("unknown host discounted")
			}
			continue
		}
		if v := s.Selection(context.Background(), q, now); v.Bonus("exit") != .2 {
			t.Fatal("unknown scope discounted")
		}
	}
	q.SourceIP, q.Host = "192.0.2.99", "other.test"
	v := s.Selection(context.Background(), q, now)
	if v.Receipt("exit", "relative_advantage", now).EffectivePoints != .05 || s.Status(now).Entries[0].EffectivePoints != .4 {
		t.Fatal("scope leaked or applied twice")
	}
	local := *e
	local.ID, local.SourceIP, local.Points, local.RawPoints = "local", q.SourceIP, .2, .2
	p.Entries = append(p.Entries, local)
	p.BaseRevision, p.Revision = 1, 2
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	v = s.Selection(context.Background(), q, now)
	if v.Entries["exit"].ID != "local" || v.Bonus("exit") != .1 {
		t.Fatal("must discount before choosing proof")
	}
}
