package smartexternal

import (
	"context"
	"math"
	"testing"
	"time"
)

func testPolicy() *RequestPolicy {
	return &RequestPolicy{Version: RequestPolicyVersion, DefaultFactor: 1, Rules: []RequestRule{{Host: "example.com", Match: "suffix", Purpose: "download", Factor: 1}}}
}

func applySnapshot(s *Store, now time.Time, policy *RequestPolicy, entries []Entry) Snapshot {
	return Snapshot{RequestPolicy: policy, SchemaVersion: SchemaVersion, Model: RelativeModel, Mode: "apply", Identity: s.Identity(), Revision: 1, AsOf: now, Entries: entries}
}

func applyStore(t *testing.T, now time.Time, policy *RequestPolicy, entries []Entry) *Store {
	t.Helper()
	s := NewStore()
	s.policyDisabled = false
	if err := s.Replace(applySnapshot(s, now, policy, entries), now); err != nil {
		t.Fatal(err)
	}
	return s
}

func entryAt(now time.Time, raw float64, age time.Duration, id, kind, exit, host, source string) Entry {
	at := now.Add(-age)
	return Entry{EvidenceKind: kind, ID: id, SourceIP: source, Service: "example.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{exit, "smart", "app"}, Hosts: []string{host}, Points: raw * math.Exp2(-age.Seconds()/HalfLife.Seconds()), RawPoints: raw, BurstRate: 1, EvidenceStart: at.Add(-time.Second), EvidenceAt: at, ExpiresAt: at.Add(Lifetime)}
}

func request(s *Store, host, source string) Scope {
	return Scope{Identity: s.Identity(), SourceIP: source, Host: host, Network: "tcp", AddressFamily: "ipv4", Chains: []string{"smart", "app"}}
}

func TestRequestPolicyMatchPrecedence(t *testing.T) {
	p := &RequestPolicy{Version: RequestPolicyVersion, DefaultFactor: .5, Rules: []RequestRule{
		{Host: "example.com", Match: "suffix", Purpose: "media", Factor: .5},
		{Host: "cdn.example.com", Match: "exact", Purpose: "download", Factor: 1},
		{Host: "example.com", Match: "suffix", Purpose: "communication", Group: "app", Factor: .25},
	}}
	cases := []struct {
		host    string
		groups  []string
		purpose string
		factor  float64
	}{
		{"cdn.example.com", []string{"smart"}, "download", 1},
		{"video.example.com", []string{"smart"}, "media", .5},
		{"video.example.com", []string{"smart", "app"}, "communication", .25},
		{"other.net", []string{"smart"}, "general", .5},
	}
	for _, c := range cases {
		purpose, factor := p.Match(c.host, c.groups)
		if purpose != c.purpose || factor != c.factor {
			t.Fatalf("%s/%v: %s %v, want %s %v", c.host, c.groups, purpose, factor, c.purpose, c.factor)
		}
	}
	var nilPolicy *RequestPolicy
	if purpose, factor := nilPolicy.Match("x", nil); purpose != "" || factor != 1 {
		t.Fatal("nil policy changed legacy scoring")
	}
}

func TestExternalRewardsUnclassifiedScopeFactors(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "unclassified_sustained", "exit", "cdn.example.com", "192.0.2.10")})
	cases := []struct {
		source string
		host   string
		factor float64
		bonus  float64
	}{
		{"192.0.2.10", "cdn.example.com", 1, .5},
		{"192.0.2.11", "cdn.example.com", .75, .375},
		{"192.0.2.10", "media.example.com", .5, .25},
		{"192.0.2.11", "media.example.com", 0, 0},
	}
	for _, c := range cases {
		v := s.Selection(context.Background(), request(s, c.host, c.source), now)
		if v.Bonus("exit") != c.bonus || v.HasBonus != (c.bonus > 0) {
			t.Fatalf("%s/%s: bonus %v has %v, want %v", c.source, c.host, v.Bonus("exit"), v.HasBonus, c.bonus)
		}
		preferred := v.PreferredEvidence("exit")
		if c.bonus == 0 {
			// 来源和主机都不匹配时不带入证据。
			if preferred != nil {
				t.Fatalf("%s/%s: unexpected preferred %+v", c.source, c.host, preferred)
			}
			continue
		}
		if preferred == nil || preferred.ScopeFactor != c.factor || preferred.Kind != "unclassified_sustained" || preferred.EffectivePoints != c.bonus {
			t.Fatalf("%s/%s: preferred %+v", c.source, c.host, preferred)
		}
	}
}

func TestExternalRewardsClassifiedEvidenceReusesAcrossHostAndSource(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "known_bandwidth", "exit", "a.example.com", "192.0.2.10")})
	v := s.Selection(context.Background(), request(s, "b.example.com", "192.0.2.11"), now)
	if v.Bonus("exit") != .5 || !v.HasBonus {
		t.Fatalf("classified evidence not reused: %+v", v.PreferredEvidence("exit"))
	}
	if p := v.PreferredEvidence("exit"); p == nil || p.Kind != "known_bandwidth" || p.ScopeFactor != 1 || p.SameHost || p.SameSource {
		t.Fatalf("unexpected preferred evidence: %+v", p)
	}
	// 新证据以 Smart 组为边界，而非外层路径。
	other := request(s, "b.example.com", "192.0.2.11")
	other.Chains = []string{"smart", "another-app"}
	if v := s.Selection(context.Background(), other, now); v.Bonus("exit") != .5 {
		t.Fatal("outer group fragmented evidence reuse")
	}
	wrong := request(s, "b.example.com", "192.0.2.11")
	wrong.Chains = []string{"other", "app"}
	if v := s.Selection(context.Background(), wrong, now); v.Bonus("exit") != 0 {
		t.Fatal("evidence leaked to another Smart group")
	}
}

func TestExternalRewardsKeepsNextValidEvidence(t *testing.T) {
	now := time.Now()
	high := entryAt(now, .5, 0, "high", "known_bandwidth", "exit", "a.example.com", "192.0.2.10")
	low := entryAt(now, .4, 0, "low", "known_bandwidth", "exit", "b.example.com", "192.0.2.10")
	s := applyStore(t, now, testPolicy(), []Entry{high, low})
	q := request(s, "b.example.com", "192.0.2.10")
	if v := s.Selection(context.Background(), q, now); v.Entries["exit"].ID != "high" {
		t.Fatalf("best evidence not preferred: %+v", v.Entries["exit"])
	}
	s.Revoke(s.Identity(), Revocation{SourceIP: "192.0.2.10", AddressFamily: "ipv4", Destination: "a.example.com", Network: "tcp", Group: "smart", Node: "exit", At: now.Add(time.Second), Until: now.Add(Lifetime)})
	if v := s.Selection(context.Background(), q, now); v.Entries["exit"].ID != "low" || v.Bonus("exit") != .4 {
		t.Fatalf("revoked evidence did not hand over: %+v", v.Entries["exit"])
	}

	// 最佳证据过期后改用次优的有效证据。
	expired := applyStore(t, now, testPolicy(), []Entry{
		entryAt(now, .9, 4*time.Minute, "old", "known_bandwidth", "exit", "a.example.com", "192.0.2.10"),
		entryAt(now, .5, time.Minute, "new", "known_bandwidth", "exit", "b.example.com", "192.0.2.10"),
	})
	if v := expired.Selection(context.Background(), request(expired, "b.example.com", "192.0.2.10"), now.Add(2*time.Minute)); v.Entries["exit"].ID != "new" || !v.HasBonus {
		t.Fatalf("expired evidence did not hand over: %+v", v.Entries["exit"])
	}
}

func TestExternalRewardsRequestScopeRevocationCannotBeBypassed(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "known_bandwidth", "exit", "a.example.com", "192.0.2.10")})
	q := request(s, "b.example.com", "192.0.2.10")
	if v := s.Selection(context.Background(), q, now); v.Bonus("exit") != .5 {
		t.Fatal("scoped evidence missing before revocation")
	}
	s.Revoke(s.Identity(), Revocation{SourceIP: "192.0.2.10", AddressFamily: "ipv4", Destination: "b.example.com", Network: "tcp", Group: "smart", Node: "exit", At: now.Add(time.Second), Until: now.Add(Lifetime)})
	v := s.Selection(context.Background(), q, now)
	if v.Bonus("exit") != 0 || v.HasBonus {
		t.Fatal("cross-host reuse bypassed the request scope revocation")
	}
	if s.Current(v, "exit", now) {
		t.Fatal("revoked request scope stayed current")
	}
}

func TestExternalRewardsTrialIntervalIsCrossHostAndPolicyOnly(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), nil)
	interval := func(string) uint64 { return 3 }
	hosts := []string{"a.example.com", "b.example.com", "a.example.com", "b.example.com", "a.example.com", "b.example.com"}
	for i, want := range []bool{false, false, true, false, false, true} {
		q := request(s, hosts[i], "192.0.2.10")
		if v := s.SelectionWithInterval(context.Background(), q, now, interval); v.Trial != want {
			t.Fatalf("request %d trial %v, want %v", i+1, v.Trial, want)
		}
	}
	// 没有校准数据时保持每十次探索一次。
	for _, interval := range []func(string) uint64{nil, func(string) uint64 { return 0 }} {
		fresh := applyStore(t, now, testPolicy(), nil)
		for i := 1; i <= 10; i++ {
			q := request(fresh, hosts[i%2], "192.0.2.10")
			if v := fresh.SelectionWithInterval(context.Background(), q, now, interval); v.Trial != (i == 10) {
				t.Fatalf("default interval trial at %d is %v", i, v.Trial)
			}
		}
	}
	// 旧快照不启用校准。
	legacy := applyStore(t, now, nil, nil)
	consulted := false
	for i := 1; i <= 10; i++ {
		q := request(legacy, "a.example.com", "192.0.2.10")
		if v := legacy.SelectionWithInterval(context.Background(), q, now, func(string) uint64 { consulted = true; return 3 }); v.Trial != (i == 10) {
			t.Fatalf("legacy interval trial at %d is %v", i, v.Trial)
		}
	}
	if consulted {
		t.Fatal("legacy selection consulted the policy interval")
	}
}

func TestExternalRewardsWithRequestDedupPreservesTrialBudget(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), nil)
	q := request(s, "a.example.com", "192.0.2.10")
	ctx := WithRequest(context.Background())
	if v := s.Selection(ctx, q, now); v.Request != 1 {
		t.Fatalf("first request turn %d", v.Request)
	}
	if v := s.Selection(ctx, q, now); v.Request != 0 || v.Trial || v.HasBonus {
		t.Fatal("retry of the same request consumed another trial turn")
	}
	for i := 2; i <= 10; i++ {
		if v := s.Selection(WithRequest(context.Background()), q, now); v.Trial != (i == 10) {
			t.Fatalf("trial at request %d is %v", i, v.Trial)
		}
	}
}

func TestExternalRewardsLegacyEvidenceStaysExact(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, nil, []Entry{entryAt(now, .5, 0, "proof", "", "exit", "a.example.com", "192.0.2.10")})
	if v := s.Selection(context.Background(), request(s, "a.example.com", "192.0.2.10"), now); !v.HasBonus || v.Bonus("exit") != .5 || v.RequestPolicyVersion != "" {
		t.Fatalf("legacy exact proof missing: %+v", v)
	}
	if v := s.Selection(context.Background(), request(s, "b.example.com", "192.0.2.10"), now); v.HasBonus || v.Entries != nil {
		t.Fatal("legacy proof leaked to another host")
	}
}

func TestExternalRewardsReceiptCarriesPolicyAndScaling(t *testing.T) {
	now := time.Now()
	s := applyStore(t, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "unclassified_sustained", "exit", "cdn.example.com", "192.0.2.10")})
	v := s.Selection(context.Background(), request(s, "cdn.example.com", "192.0.2.11"), now)
	v.Comparison = &SelectionComparison{PreferredNode: "exit", CalibrationFactor: .5}
	receipt := v.Receipt("exit", "relative_advantage", now)
	if receipt.RequestPolicyVersion != RequestPolicyVersion || receipt.RequestPurpose != "download" || receipt.RequestFactor != 1 ||
		receipt.EffectivePoints != .375 || receipt.SelectionComparison == nil || receipt.SelectionComparison.CalibrationFactor != .5 {
		t.Fatalf("incomplete receipt: %+v", receipt)
	}
	receipt.FlowID = "flow-1"
	if receipt.FlowID != "flow-1" || !receipt.Applied {
		t.Fatalf("receipt fields lost: %+v", receipt)
	}
}

func TestExternalRewardsRejectInvalidRequestPolicyAndEvidenceAtomically(t *testing.T) {
	now := time.Now()
	mutations := []func(*Snapshot){
		func(p *Snapshot) { p.RequestPolicy = nil; p.Entries[0].EvidenceKind = "known_bandwidth" },
		func(p *Snapshot) { p.Entries[0].EvidenceKind = "guessed" },
		func(p *Snapshot) { p.RequestPolicy.Version = "other" },
		func(p *Snapshot) { p.RequestPolicy.Rules = nil },
		func(p *Snapshot) { p.RequestPolicy.Rules = append(p.RequestPolicy.Rules, p.RequestPolicy.Rules[0]) },
		func(p *Snapshot) { p.RequestPolicy.Rules[0].Factor = 1.5 },
		func(p *Snapshot) { p.RequestPolicy.Rules[0].Purpose = "bulk" },
		func(p *Snapshot) { p.RequestPolicy.Rules[0].Host = "bad host" },
		func(p *Snapshot) { p.Mode = "observe"; p.Model = Model },
	}
	for i, mutate := range mutations {
		s := NewStore()
		s.policyDisabled = false
		p := applySnapshot(s, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "known_bandwidth", "exit", "a.example.com", "192.0.2.10")})
		mutate(&p)
		if err := s.Replace(p, now); err == nil {
			t.Fatalf("mutation %d accepted", i)
		}
		if status := s.Status(now); status.Revision != 0 || status.SnapshotMode != "none" {
			t.Fatalf("mutation %d changed the store", i)
		}
	}
	s := applyStore(t, now, testPolicy(), []Entry{entryAt(now, .5, 0, "proof", "known_bandwidth", "exit", "a.example.com", "192.0.2.10")})
	status := s.Status(now)
	if !status.SupportsRequestPolicy || !status.SupportsEvidenceScope || status.RequestPolicyVersion != RequestPolicyVersion {
		t.Fatalf("capabilities not advertised: %+v", status)
	}
}
