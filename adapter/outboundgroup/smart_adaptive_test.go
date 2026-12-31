package outboundgroup

import (
	"context"
	"errors"
	"io"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	A "github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

type adaptiveExit struct {
	C.Proxy
	id, via string
	delay   uint16
}

func (e adaptiveExit) SmartRouteID() string              { return e.id }
func (e adaptiveExit) SmartDialerProxy() string          { return e.via }
func (e adaptiveExit) LastDelayForTestUrl(string) uint16 { return e.delay }

func TestAdaptivePoolIdentityAndBusiness(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "A"), "v1", "shared", 50}
	b := adaptiveExit{contractEchoProxy(t, "B"), "b", "shared", 80}
	c := adaptiveExit{contractEchoProxy(t, "C"), "c", "", 120}
	s := newTCPContractGroup(t, a, b, c)
	s.adaptive = newAdaptivePool(2)
	m := auditMetadata()
	choose := func() []C.Proxy { _, pool := s.dialMembers(t.Context(), m, false, false); return pool }
	pick := choose()
	require.Equal(t, "A", pick[0].Name())
	require.Equal(t, "C", pick[1].Name())
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{a})
	s.adaptive.record(&smartDelivery{EndpointID: "v1", Network: "tcp", Purpose: smartRequestPurpose(m), service: m.SmartService, Outcome: "transport_error"})
	require.Equal(t, "B", choose()[0].Name())
	m.SmartTarget = "other-service"
	require.Equal(t, "A", choose()[0].Name())
	m.SmartTarget = "audit-target"
	a.id = "v2"
	s.providerProxies = []C.Proxy{a, b, c}
	require.Equal(t, "A", choose()[0].Name())
	require.Equal(t, key, s.unwrapKey(m))
	_, pinned, _, _, _ := s.selectCandidates(m, choose(), true)
	require.False(t, pinned)
	old := scoreTarget(m)
	s.providerProxies = []C.Proxy{c, a, b}
	choose()
	require.Equal(t, old, scoreTarget(m))
}
func TestAdaptiveSamplingWindow(t *testing.T) {
	a := newAdaptivePool(2)
	now := time.Now()
	m := auditMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.5")
	var count atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if a.admit(m, "delivery", now) {
				count.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, count.Load())
	require.False(t, a.admit(m, "delivery", now.Add(29*time.Second)))
	require.True(t, a.admit(m, "delivery", now.Add(30*time.Second)))
	m.SrcIP = netip.MustParseAddr("192.0.2.6")
	require.True(t, a.admit(m, "delivery", now))
	m.Host = "other.example"
	require.True(t, a.admit(m, "delivery", now))
}

type adaptiveTracker struct {
	statistic.Tracker
	info *statistic.TrackerInfo
}

func (t adaptiveTracker) Info() *statistic.TrackerInfo { return t.info }
func (t adaptiveTracker) ID() string                   { return "id" }
func TestAdaptiveDeliveredBeforeError(t *testing.T) {
	s := newTCPContractGroup(t)
	info := &statistic.TrackerInfo{Metadata: auditMetadata(), Chain: C.Chain{"A", s.Name()}}
	for _, down := range []int64{0, 100} {
		d := &smartDelivery{ConfigurationID: smartexternal.Default.Identity().ConfigurationID, chain: info.Chain, readErr: &A.TypedValue[error]{}, writeErr: &A.TypedValue[error]{}}
		d.readErr.Store(errors.New("read reset"))
		info.DownloadTotal.Store(down)
		if down > 0 {
			d.firstResponse(77)
		}
		d.finish(s, adaptiveTracker{info: info})
		if down == 0 {
			require.Equal(t, "transport_error", d.Outcome)
			require.Nil(t, d.FirstResponseMS)
		} else {
			require.Equal(t, "response_then_error", d.Outcome)
			require.EqualValues(t, 77, *d.FirstResponseMS)
		}
	}
}

func TestAdaptiveDialExcludesOldWinner(t *testing.T) {
	slow := adaptiveExit{contractEchoProxy(t, "slow"), "old", "", 800}
	fast := adaptiveExit{contractEchoProxy(t, "fast"), "new", "", 50}
	s := newTCPContractGroup(t, slow, fast)
	s.adaptive = newAdaptivePool(1)
	m := auditMetadata()
	m.Type = C.REDIR
	_, pool := s.dialMembers(t.Context(), m, false, false)
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{slow})
	c := s.externalChoice(t.Context(), m, pool, pool, false, false)
	require.Equal(t, []string{"fast"}, c.selection.Comparison.CandidateNodes)
	require.Equal(t, "new", c.selection.Comparison.PreferredEndpointID)
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "fast")
}

func TestProgressiveBusinessRecovery(t *testing.T) {
	p := contractEchoProxy(t, "a")
	all := []C.Proxy{p}
	h := smartDialHealth{progressive: true}
	now := time.Now()
	fail := func() { h.recordAt(all, p, now, false, now) }
	fail()
	now = now.Add(time.Second)
	fail()
	for _, pause := range []time.Duration{time.Minute, 3 * time.Minute, 10 * time.Minute, 30 * time.Minute, 30 * time.Minute} {
		now = now.Add(time.Second)
		fail()
		now = now.Add(pause - time.Second)
		require.False(t, h.admitTrial(all, "a", now.Add(-time.Nanosecond)))
		require.True(t, h.admitTrial(all, "a", now))
		require.False(t, h.admitTrial(all, "a", now))
		h.recordAt(all, p, now, true, now)
		require.False(t, h.admitTrial(all, "a", now.Add(time.Second)))
		if pause == 30*time.Minute && h.nodes["a"].proofs == 0 {
			h.confirm(all, "a", now, true, now)
			require.False(t, h.admitTrial(all, "a", now.Add(time.Second)))
			now = now.Add(11 * time.Second)
			require.True(t, h.admitTrial(all, "a", now))
		}
		fail()
	}
	now = now.Add(30 * time.Minute)
	require.True(t, h.admitTrial(all, "a", now))
	h.confirm(all, "a", now, true, now)
	h.confirm(all, "a", now, true, now)
	require.Equal(t, 1, h.nodes["a"].proofs)
	now = now.Add(10 * time.Second)
	require.True(t, h.admitTrial(all, "a", now))
	h.confirm(all, "a", now, true, now)
	require.True(t, h.admitTrial(all, "a", now))
	require.True(t, h.nodes["a"].until.IsZero())
	now = now.Add(31 * time.Minute)
	fail()
	now = now.Add(time.Second)
	fail()
	require.Equal(t, 1, h.nodes["a"].level)
}

func TestAdaptiveSourceBudget(t *testing.T) {
	a := newAdaptivePool(3)
	m := auditMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.5")
	now := time.Now()
	for _, h := range []string{"a", "b", "c", "d", "e", "f"} {
		m.Host = h + ".example"
		require.True(t, a.admit(m, "delivery", now))
	}
	m.Host = "next.example"
	require.False(t, a.admit(m, "delivery", now))
	require.True(t, a.admit(m, "model", now))
	require.True(t, a.admit(m, "delivery", now.Add(30*time.Second)))
}

func TestAdaptiveInterruptedAndSlowReserve(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "a"), "a", "", 40}
	b := adaptiveExit{contractEchoProxy(t, "b"), "b", "", 60}
	c := adaptiveExit{contractEchoProxy(t, "c"), "c", "", 120}
	s := newTCPContractGroup(t, a, b, c)
	s.adaptive = newAdaptivePool(3)
	m := auditMetadata()
	all, _ := s.dialMembers(t.Context(), m, false, false)
	ms := int64(1400)
	d := smartDelivery{EndpointID: "a", Network: "tcp", Purpose: smartRequestPurpose(m), Outcome: "response_then_error", FirstResponseMS: &ms, service: m.SmartService, SustainedRate: 500000}
	for i := 0; i < 8; i++ {
		s.adaptive.record(&d)
	}
	r, ok := s.adaptive.quality.Get(qualityKey{"a", m.SmartService, "tcp", d.Purpose})
	require.True(t, ok)
	require.EqualValues(t, 8, r.Interrupted)
	require.Zero(t, r.Responses)
	require.Zero(t, r.Transfers)
	d.EndpointID = "b"
	d.Outcome = "response"
	for i := 0; i < 5; i++ {
		s.adaptive.record(&d)
	}
	_, pool := s.dialMembers(t.Context(), m, false, false)
	require.Len(t, pool, 1)
	require.Equal(t, "c", pool[0].Name())
	require.Len(t, s.adaptiveCandidates(t.Context(), m, all, all[:2], true), 2)
	s.fallback = &smartFallback{noEligible: true}
	require.Empty(t, s.adaptiveCandidates(t.Context(), m, all, all[:2], true))
}

func TestAdaptiveCoolingHandsOffAndLimitsTrials(t *testing.T) {
	p := contractEchoProxy(t, "primary")
	b := contractEchoProxy(t, "backup")
	main, full := fallbackPair(t, []C.Proxy{p}, []C.Proxy{b})
	main.adaptive = newAdaptivePool(1)
	full.adaptive = newAdaptivePool(1)
	main.businessHealth().progressive = true
	members := main.GetProxies(false)
	now := time.Now()
	main.businessHealth().recordAt(members, p, now.Add(-2*time.Second), false, now)
	main.businessHealth().recordAt(members, p, now.Add(-time.Second), false, now)
	conn, err := main.DialContext(t.Context(), fallbackMetadata())
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "backup")
	var admitted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if main.businessHealth().admitTrial(members, p.Name(), now.Add(time.Minute)) {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
	main.businessHealth().confirm(members, p.Name(), now.Add(time.Minute), false, now.Add(time.Minute))
	require.False(t, main.businessHealth().admitTrial(members, p.Name(), now.Add(3*time.Minute)))
	require.True(t, main.businessHealth().admitTrial(members, p.Name(), now.Add(4*time.Minute)))
}

func TestAdaptiveSilentDelivery(t *testing.T) {
	s := newTCPContractGroup(t)
	s.adaptive = newAdaptivePool(2)
	info := &statistic.TrackerInfo{Metadata: auditMetadata(), Chain: C.Chain{"A", s.Name()}}
	for _, tt := range []struct {
		upload int64
		age    time.Duration
		err    error
		out    string
	}{
		{0, time.Minute, nil, "idle"}, {100, 10 * time.Millisecond, nil, "upload_only"}, {100, 3 * time.Second, context.Canceled, "canceled"}, {100, 3 * time.Second, nil, "no_response"},
	} {
		d := &smartDelivery{EndpointID: "test-route", Node: "A", Purpose: "general", Network: "tcp", ConfigurationID: smartexternal.Default.Identity().ConfigurationID, chain: info.Chain, readErr: &A.TypedValue[error]{}, writeErr: &A.TypedValue[error]{}}
		d.written.Store(time.Now().Add(-tt.age))
		info.UploadTotal.Store(tt.upload)
		if tt.err != nil {
			d.readErr.Store(tt.err)
		}
		d.finish(s, adaptiveTracker{info: info})
		require.Equal(t, tt.out, d.Outcome)
		require.Equal(t, tt.out == "no_response", d.evaluable())
	}
	r, found := s.adaptive.quality.Get(qualityKey{"test-route", "", "tcp", "general"})
	require.True(t, found)
	require.EqualValues(t, 1, r.Silent)
	require.EqualValues(t, 1, r.count())
	require.Equal(t, 0.5, r.failureCost())
	require.False(t, r.reserveOnly())
}

func TestAdaptiveRoutesSurviveRefresh(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "A"), "old", "", 50}
	b := adaptiveExit{contractEchoProxy(t, "B"), "other", "", 90}
	s := newTCPContractGroup(t, a, b)
	s.adaptive = newAdaptivePool(2)
	s.businessHealth().progressive = true
	m := fallbackMetadata()
	all, pool := s.dialMembers(t.Context(), m, false, false)
	s.selectCandidates(m, pool, true)
	key := s.unwrapKey(m)
	target := scoreTarget(m)
	statsKey := smart.FormatDBKey(smart.KeyTypeStats, s.configName, s.Name(), target, routeID(a))
	s.store.GetOrCreateAtomicRecord(statsKey, s.Name(), s.configName, target, routeID(a)).SetConnectTime(321)
	cached := s.store.PublishRouteWinner(s.Name(), s.configName, key, nil, "A", "old", time.Time{}, nil)
	require.NotEmpty(t, cached)
	defer s.store.DeleteUnwrapResult(s.Name(), s.configName, key)
	b.id = "new-b"
	s.providerProxies = []C.Proxy{a, b}
	all, pool = s.dialMembers(t.Context(), m, false, false)
	_, pinned, _, _, _ := s.selectCandidates(m, pool, true)
	require.True(t, pinned)
	now := time.Now()
	s.businessHealth().record(all, a, now.Add(-time.Second), false)
	s.businessHealth().record(all, a, now, false)
	a.id, b.id = "new-a", "old"
	s.providerProxies = []C.Proxy{a, b}
	all, pool = s.dialMembers(t.Context(), m, false, false)
	_, pinned, _, _, _ = s.selectCandidates(m, pool, true)
	require.False(t, pinned)
	require.EqualValues(t, 321, s.getHistoryConnectStats(m, b))
	require.Zero(t, s.getHistoryConnectStats(m, a))
	require.True(t, s.businessHealth().delayed(all, b, now))
	require.False(t, s.businessHealth().delayed(all, a, now))
	names, scores := s.resolveRankedRoutes([]string{"other", "old"}, []float64{1, 0.8}, all)
	require.Equal(t, []string{"B"}, names)
	require.Equal(t, []float64{0.8}, scores)
}

func TestAdaptiveBackupPreservesDeliveryOrder(t *testing.T) {
	quick := adaptiveExit{contractEchoProxy(t, "fast-probe"), "a", "", 20}
	proven := adaptiveExit{contractEchoProxy(t, "proven"), "b", "", 150}
	main, backup := fallbackPair(t, nil, []C.Proxy{quick, proven})
	main.adaptive = newAdaptivePool(1)
	backup.adaptive = newAdaptivePool(2)
	main.linkAdaptiveBackup()
	m := fallbackMetadata()
	ms := int64(120)
	for i := 0; i < 3; i++ {
		main.adaptive.record(&smartDelivery{EndpointID: "b", Network: "tcp", Purpose: smartRequestPurpose(m), service: m.SmartTarget, Outcome: "response", FirstResponseMS: &ms})
	}
	ctx := context.WithValue(t.Context(), smartBackupKey{}, &smartBackup{group: backup.Name()})
	_, pool := backup.dialMembers(ctx, m, false, false)
	picks, _, _, _, _ := backup.dialCandidates(ctx, m, pool, true)
	require.Equal(t, "proven", picks[0].Name())
}

func TestDeliveryCloseEvidence(t *testing.T) {
	require.ErrorIs(t, smartTransferError(io.ErrClosedPipe, syscall.ECONNRESET), syscall.ECONNRESET)
	s := newTCPContractGroup(t)
	for _, network := range []string{"tcp", "udp"} {
		info := &statistic.TrackerInfo{Metadata: auditMetadata()}
		info.UploadTotal.Store(1510)
		d := &smartDelivery{EndpointID: "route", business: "web", Network: network, ConfigurationID: smartexternal.Default.Identity().ConfigurationID, readErr: &A.TypedValue[error]{}, writeErr: &A.TypedValue[error]{}}
		d.written.Store(time.Now().Add(-5 * time.Second))
		d.readErr.Store(io.ErrClosedPipe)
		d.finish(s, adaptiveTracker{info: info})
		require.Equal(t, "canceled", d.Outcome)
		require.Equal(t, "closed_pipe", d.ErrorClass)
		require.False(t, d.evaluable())
		require.Empty(t, d.HealthAction)
	}
}

func TestDeliveryIdleAtClose(t *testing.T) {
	p := contractEchoProxy(t, "peer")
	s := newTCPContractGroup(t, p)
	for _, mode := range []string{"idle", "active", "silent"} {
		info := &statistic.TrackerInfo{Metadata: fallbackMetadata(), Start: time.Now().Add(-10 * time.Minute)}
		d := &smartDelivery{Network: "tcp", ConfigurationID: smartexternal.Default.Identity().ConfigurationID, readErr: &A.TypedValue[error]{}, writeErr: &A.TypedValue[error]{}}
		o := smartDownloadObserver{delivery: d, group: s, proxy: p}
		if mode != "silent" {
			info.DownloadTotal.Add(1024)
		}
		o.observe(adaptiveTracker{info: info}, info.Start.Add(time.Minute), false)
		if mode == "active" {
			info.DownloadTotal.Add(1)
		}
		o.observe(adaptiveTracker{info: info}, info.Start.Add(10*time.Minute), true)
		switch mode {
		case "silent":
			require.Nil(t, d.DownloadIdleMS)
		case "active":
			require.EqualValues(t, 0, *d.DownloadIdleMS)
		case "idle":
			require.EqualValues(t, 540000, *d.DownloadIdleMS)
		}
	}
}

func TestTCPPostResponseClose(t *testing.T) {
	s := newTCPContractGroup(t)
	for _, tc := range []struct {
		err     error
		outcome string
	}{
		{io.EOF, "response"}, {io.ErrClosedPipe, "canceled"}, {errors.New("stream closed"), "response_then_close"},
		{errors.New("stream closed: connection reset"), "response_then_error"}, {syscall.ECONNRESET, "response_then_error"},
	} {
		info := &statistic.TrackerInfo{Metadata: auditMetadata()}
		info.DownloadTotal.Store(8800)
		info.NoteRelayEnd(false, tc.err)
		d := &smartDelivery{EndpointID: "route", business: "web", Network: "tcp", ConfigurationID: smartexternal.Default.Identity().ConfigurationID, readErr: &A.TypedValue[error]{}, writeErr: &A.TypedValue[error]{}}
		d.firstResponse(80)
		d.readErr.Store(tc.err)
		d.finish(s, adaptiveTracker{info: info})
		require.Equal(t, tc.outcome, d.Outcome)
		if tc.outcome == "response_then_close" {
			require.False(t, d.evaluable())
			require.EqualValues(t, 80, *d.FirstResponseMS)
			require.Empty(t, d.HealthAction)
		}
	}
}
