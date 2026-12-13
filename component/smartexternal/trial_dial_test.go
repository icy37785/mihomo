package smartexternal

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func newTrialDialStore(t *testing.T) (*Store, Snapshot) {
	t.Helper()
	s := NewStore()
	s.policyDisabled = false
	now := time.Date(2026, time.December, 12, 0, 0, 0, 0, time.UTC)
	p := applySnapshot(s, now, nil, nil)
	if err := s.Replace(p, now); err != nil {
		t.Fatal(err)
	}
	return s, p
}

func reserveTrialDial(t *testing.T, s *Store, scope Scope, now time.Time, want string) Selection {
	t.Helper()
	for i := 0; i < 10; i++ {
		v := s.Selection(context.Background(), scope, now)
		if v.Trial {
			if got := s.Challenger(v, []string{"baseline", "challenger"}, "baseline", now); got != want {
				t.Fatalf("%s trial at %s chose %q, want %q", scope.Network, now, got, want)
			}
			return v
		}
	}
	t.Fatal("expected a trial within ten new requests")
	return Selection{}
}

func trialScope(p Snapshot, network string, chains ...string) Scope {
	return Scope{Identity: p.Identity, SourceIP: "192.0.2.10", Host: "a.example.com", Network: network, AddressFamily: "ipv4", Chains: chains}
}

func TestExternalRewardsTrialDialAvoidanceScopeAndExpiry(t *testing.T) {
	s, p := newTrialDialStore(t)
	at := p.AsOf
	tcp := trialScope(p, "tcp", "smart")
	udp := trialScope(p, "udp", "smart")
	other := trialScope(p, "tcp", "other")
	first := reserveTrialDial(t, s, tcp, at, "challenger")
	s.RecordTrialDial(first, "challenger", false, at)
	s.RecordTrialDial(first, "challenger", false, at) // 同一请求只计一次。
	at = at.Add(time.Second)
	second := reserveTrialDial(t, s, tcp, at, "challenger")
	s.RecordTrialDial(second, "challenger", false, at)
	p.BaseRevision, p.Revision = 1, 2
	p.AsOf = at
	if err := s.Replace(p, at); err != nil {
		t.Fatal(err)
	}
	reserveTrialDial(t, s, tcp, at, "")
	reserveTrialDial(t, s, udp, at, "challenger")
	reserveTrialDial(t, s, other, at, "challenger")
	reserveTrialDial(t, s, tcp, at.Add(time.Minute-time.Millisecond), "")
	reserveTrialDial(t, s, tcp, at.Add(time.Minute), "challenger")
	reserveTrialDial(t, s, tcp, at.Add(time.Minute+time.Millisecond), "challenger")
}

func TestExternalRewardsTrialDialSuccessAndLateResults(t *testing.T) {
	s, p := newTrialDialStore(t)
	at := p.AsOf
	scope := trialScope(p, "tcp", "smart")
	first := reserveTrialDial(t, s, scope, at, "challenger")
	s.RecordTrialDial(first, "challenger", false, at)
	pending := reserveTrialDial(t, s, scope, at, "challenger")
	success := reserveTrialDial(t, s, scope, at, "challenger")
	s.RecordTrialDial(success, "challenger", true, at)
	s.RecordTrialDial(pending, "challenger", false, at) // 旧结果不能反写。
	reserveTrialDial(t, s, scope, at, "challenger")

	s.ResetConfiguration()
	p.Identity = s.Identity()
	p.BaseRevision, p.Revision = 0, 1
	if err := s.Replace(p, at); err != nil {
		t.Fatal(err)
	}
	scope = trialScope(p, "tcp", "smart")
	s.RecordTrialDial(success, "challenger", false, at)
	if fresh := reserveTrialDial(t, s, scope, at, "challenger"); len(fresh.trialScope.dialResults) != 0 {
		t.Fatal("a previous configuration populated the new trial history")
	}
}

func TestExternalRewardsTrialDialHistoryIsBounded(t *testing.T) {
	s, p := newTrialDialStore(t)
	scope := trialScope(p, "udp", "smart")
	for i := 0; i < 2*trialDialHistoryLimit; i++ {
		at := p.AsOf.Add(time.Duration(i) * time.Millisecond)
		name := strconv.Itoa(i)
		var v Selection
		for !v.Trial {
			v = s.Selection(context.Background(), scope, at)
		}
		if got := s.Challenger(v, []string{name}, "", at); got != name {
			t.Fatalf("expected new candidate %q, chose %q", name, got)
		}
		s.RecordTrialDial(v, name, false, at)
		if n := len(v.trialScope.dialResults); n > trialDialHistoryLimit {
			t.Fatalf("trial history has %d records, maximum %d", n, trialDialHistoryLimit)
		}
	}
}
