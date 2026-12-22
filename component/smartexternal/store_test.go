package smartexternal

import (
	"context"
	C "github.com/metacubex/mihomo/constant"
	"math"
	"os"
	"sync"
	"testing"
	"time"
)

func rewardFixture(s *Store, now time.Time) Snapshot {
	return Snapshot{SchemaVersion: 1, Model: Model, Mode: "observe", Identity: s.Identity(), Revision: 1, AsOf: now, Entries: []Entry{{ID: "proof", SourceIP: "192.0.2.10", Service: "figma.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"exit", "smart", "app"}, Hosts: []string{"www.figma.com"}, Points: 20, RawPoints: 20, BurstRate: 20, EvidenceStart: now.Add(-time.Second), EvidenceAt: now, ExpiresAt: now.Add(Lifetime)}}}
}
func TestExternalRewardsExpireAndRejectAppliedOrStaleSnapshots(t *testing.T) {
	s := NewStore()
	now := time.Now()
	snapshot := rewardFixture(s, now)
	if err := s.Replace(snapshot, now); err != nil {
		t.Fatal(err)
	}
	snapshot.Entries[0].Chains[0] = "modified" // input memory is not owned by the store
	state := s.Status(now.Add(HalfLife))
	if state.Applied || state.Mode != "observe" || state.Entries[0].EffectivePoints != 10 || state.Entries[0].Chains[0] != "exit" {
		t.Fatalf("unsafe status: %+v", state)
	}
	state.Entries[0].Chains[0] = "modified" // output memory is not owned by the store
	if got := s.Status(now.Add(Lifetime)); got.Entries[0].EffectivePoints != 0 || got.Entries[0].Eligibility != "expired" || got.Entries[0].Chains[0] != "exit" {
		t.Fatalf("expired or mutable proof: %+v", got)
	}
	if err := s.Replace(snapshot, now); err == nil {
		t.Fatal("stale revision accepted")
	}
	bad := rewardFixture(s, now)
	bad.Revision = 2
	bad.BaseRevision = 1
	bad.Mode = "apply"
	if err := s.Replace(bad, now); err == nil {
		t.Fatal("apply enabled through data plane")
	}
	bad.Mode = "observe"
	bad.ConfigurationID = "old-config"
	if err := s.Replace(bad, now); err == nil {
		t.Fatal("wrong configuration accepted")
	}
	if s.Status(now).Revision != 1 {
		t.Fatal("invalid snapshot changed revision")
	}
	s.ResetConfiguration()
	if err := s.Replace(rewardFixture(NewStore(), now), now); err == nil {
		t.Fatal("other runtime accepted")
	}
	if s.Status(now).Revision != 0 {
		t.Fatal("configuration retained old overlay")
	}
}
func TestExternalRewardsRevokeOnlyMatchingScopeAndNeverResurrect(t *testing.T) {
	s := NewStore()
	now := time.Now()
	snapshot := rewardFixture(s, now)
	if err := s.Replace(snapshot, now); err != nil {
		t.Fatal(err)
	}
	rev := Revocation{SourceIP: "192.0.2.10", AddressFamily: "ipv6", Destination: "www.figma.com", Network: "tcp", Group: "smart", Node: "exit", At: now.Add(time.Second), Until: now.Add(Lifetime), FlowID: "flow"}
	s.Revoke(s.Identity(), rev)
	if s.Status(now.Add(2 * time.Second)).Entries[0].EffectivePoints == 0 {
		t.Fatal("another address family revoked proof")
	}
	rev.AddressFamily = "ipv4"
	s.Revoke(s.Identity(), rev)
	if s.Status(now.Add(2 * time.Second)).Entries[0].EffectivePoints != 0 {
		t.Fatal("matching failure did not revoke proof")
	}
	s.Release(s.Identity(), "flow", now.Add(3*time.Second))
	if s.Status(now.Add(4 * time.Second)).Entries[0].EffectivePoints != 0 {
		t.Fatal("late reply revived old proof")
	}
	// Only wholly new bandwidth evidence may earn a new bonus after the hold.
	newer := rewardFixture(s, now.Add(5*time.Second))
	newer.BaseRevision = 1
	newer.Revision = 2
	if err := s.Replace(newer, now.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if s.Status(now.Add(5 * time.Second)).Entries[0].EffectivePoints != 20 {
		t.Fatal("new evidence could not revalidate")
	}
	oldIdentity := s.Identity()
	s.ResetConfiguration()
	s.Revoke(oldIdentity, rev)
	if len(s.Status(now).Revocations) != 0 {
		t.Fatal("late failure poisoned replacement configuration")
	}
}
func TestExternalRewardsMatchFullOrderedChainAndConcurrentReaders(t *testing.T) {
	s := NewStore()
	now := time.Now()
	snapshot := rewardFixture(s, now)
	if err := s.Replace(snapshot, now); err != nil {
		t.Fatal(err)
	}
	scope := Scope{Identity: s.Identity(), SourceIP: "192.0.2.10", Host: "www.figma.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"exit", "smart", "app"}}
	altered := scope
	altered.Chains = []string{"app", "smart", "exit"}
	if s.Observe(altered, now) != nil {
		t.Fatal("reversed chain inherited evidence")
	}
	altered = scope
	altered.SourceIP = "192.0.2.11"
	if s.Observe(altered, now) != nil {
		t.Fatal("another source inherited evidence")
	}
	decision := s.Observe(scope, now)
	if decision == nil || decision.Applied || decision.WinnerRecheck != "not_executed_observe_mode" || decision.EffectivePoints != 20 {
		t.Fatalf("unsafe observation: %+v", decision)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				s.Observe(scope, now)
				s.Status(now)
			}
		}()
	}
	wg.Wait()
	if s.Status(now).ObservedMatches != 401 {
		t.Fatal("observations lost under concurrency")
	}
}
func TestExternalRewardsValidateEntireSnapshotBeforeReplacement(t *testing.T) {
	now := time.Now()
	for _, mutate := range []func(*Snapshot){
		func(p *Snapshot) { p.Entries[0].Points = math.NaN() },
		func(p *Snapshot) { p.Entries[0].ExpiresAt = now.Add(2 * Lifetime) },
		func(p *Snapshot) { p.Entries[0].Points = 40 },
		func(p *Snapshot) { p.Entries[0].Chains = []string{"DIRECT"} },
		func(p *Snapshot) { p.Entries = append(p.Entries, p.Entries[0]) },
		func(p *Snapshot) { p.AsOf = now.Add(time.Second) },
	} {
		s := NewStore()
		p := rewardFixture(s, now)
		mutate(&p)
		if err := s.Replace(p, now); err == nil {
			t.Fatalf("invalid snapshot accepted: %+v", p)
		}
		if s.Status(now).Revision != 0 {
			t.Fatal("part of invalid snapshot took effect")
		}
	}
}

func TestExternalRewardsUnknownRemoteFamilyDoesNotMatchKnownFamily(t *testing.T) {
	s := NewStore()
	now := time.Now()
	snapshot := rewardFixture(s, now)
	snapshot.Entries[0].AddressFamily = "unknown"
	if err := s.Replace(snapshot, now); err != nil {
		t.Fatal(err)
	}
	scope := Scope{Identity: s.Identity(), SourceIP: "192.0.2.10", Host: "www.figma.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"exit", "smart", "app"}}
	if s.Observe(scope, now) != nil {
		t.Fatal("remote DNS proof transferred to known IPv4")
	}
	scope.AddressFamily = "unknown"
	if decision := s.Observe(scope, now); decision == nil || decision.EffectivePoints != 20 {
		t.Fatalf("actual remote-resolved delivery ignored: %+v", decision)
	}
}

func TestExternalRewardsActiveScopeExpiryAndRetryBudget(t *testing.T) {
	s := NewStore()
	s.policyDisabled = false
	now := time.Now()
	p := rewardFixture(s, now)
	p.Mode = "apply"
	p.Model = RelativeModel
	p.Entries[0].RawPoints = .5
	p.Entries[0].Points = .5
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	q := Scope{Identity: s.Identity(), SourceIP: "192.0.2.10", Host: "www.figma.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"smart", "app"}}
	for i := 1; i <= 10; i++ {
		ctx := WithRequest(context.Background())
		first := s.Selection(ctx, q, now)
		again := s.Selection(ctx, q, now)
		if !first.HasBonus || first.Trial != (i == 10) || again.Trial {
			t.Fatalf("incorrect trial turn %d", i)
		}
	}
	other := q
	other.Chains = []string{"smart", "another-app"}
	if view := s.Selection(context.Background(), other, now); view.HasBonus || view.Trial {
		t.Fatal("another chain inherited reward")
	}
	for i := 2; i <= 10; i++ {
		if v := s.Selection(context.Background(), other, now); v.HasBonus || v.Trial != (i == 10) {
			t.Fatal("cold scope never explored or inherited proof")
		}
	}
	if v := s.Selection(context.Background(), q, now.Add(Lifetime)); v.HasBonus || v.Trial {
		t.Fatal("expired preference survived")
	}
	p.Mode = "observe"
	p.Model = Model
	p.Revision++
	p.BaseRevision = 1
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	if s.Selection(context.Background(), q, now).HasBonus {
		t.Fatal("explicit observe still applied")
	}
}

func TestExternalRewardsPolicySurvivesSnapshotsAndRestart(t *testing.T) {
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	defer C.SetHomeDir(home)
	s := NewStore()
	now := time.Now()
	snap := rewardFixture(s, now)
	snap.Mode, snap.Model = "apply", RelativeModel
	snap.Entries[0].RawPoints, snap.Entries[0].Points = .5, .5
	if err := s.Replace(snap, now); err != nil {
		t.Fatal(err)
	}
	scope := Scope{Identity: s.Identity(), SourceIP: "192.0.2.10", Host: "www.figma.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"smart", "app"}}
	check := func(want bool) {
		t.Helper()
		p, err := s.ReloadPolicy()
		if err != nil || p.Applied != want || s.Status(now).Applied != want || s.Selection(context.Background(), scope, now).HasBonus != want {
			t.Fatalf("policy=%+v expected %v err=%v", p, want, err)
		}
	}
	check(false)
	path := C.Path.Resolve("smart-external-rewards-applied.json")
	if err := os.WriteFile(path, []byte("false"), 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
	snap.BaseRevision, snap.Revision = 1, 2
	if err := s.Replace(snap, now); err != nil {
		t.Fatal(err)
	}
	if s.Status(now).Applied || s.Selection(context.Background(), scope, now).Revision != 0 {
		t.Fatal("publisher re-enabled selection")
	}
	s = NewStore()
	s.ResetConfiguration()
	if p, err := s.ReloadPolicy(); err != nil || p.Applied || p.Revision != 0 {
		t.Fatalf("restart: %+v %v", p, err)
	}
	if err := os.WriteFile(path, []byte("true"), 0600); err != nil {
		t.Fatal(err)
	}
	if p, err := s.ReloadPolicy(); err != nil || !p.Applied || p.Revision != 0 {
		t.Fatalf("enable without publisher: %+v %v", p, err)
	}
}

func TestExternalRewardsEvidenceAndRotationClocks(t *testing.T) {
	at := time.Now()
	s := NewStore()
	snapshot := rewardFixture(s, at)
	snapshot.AsOf = at.Add(HalfLife)
	snapshot.Entries[0].Points /= 2
	if err := s.Replace(snapshot, snapshot.AsOf); err != nil {
		t.Fatal(err)
	}
	for _, age := range []time.Duration{HalfLife, Lifetime - time.Nanosecond, Lifetime} {
		got := s.Status(at.Add(age)).Entries[0].EffectivePoints
		want := snapshot.Entries[0].RawPoints * math.Exp2(-float64(age)/float64(HalfLife))
		if age >= Lifetime {
			want = 0
		}
		if math.Abs(got-want) > 1e-12 {
			t.Fatalf("age %v: got %g want %g", age, got, want)
		}
	}
	snapshot.BaseRevision, snapshot.Revision = 1, 2
	snapshot.Entries[0].ExpiresAt = snapshot.AsOf.Add(Lifetime)
	if err := s.Replace(snapshot, snapshot.AsOf); err == nil {
		t.Fatal("republishing must not renew old evidence")
	}
	s = NewStore()
	s.snapshot.Mode = "apply"
	s.trials = map[string]*trialState{"group": {lastUsed: at}}
	s.indexRoutes(at.Add(5*time.Minute - time.Nanosecond))
	if s.trials["group"] == nil {
		t.Fatal("rotation discarded early")
	}
	s.indexRoutes(at.Add(5 * time.Minute))
	if s.trials["group"] != nil {
		t.Fatal("rotation persisted beyond five minutes")
	}
}
