package outboundgroup

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestDeliveryRaceContract(t *testing.T) {
	for _, slowOnly := range []bool{false, true} {
		a := contractEchoProxy(t, "cheap")
		b := tcpContractExit("steady", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
			select {
			case <-time.After(420 * time.Millisecond):
				return tcpContractConn("steady"), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		s := newTCPContractGroup(t, a, b)
		m := fallbackMetadata()
		m.SmartBusiness = "web"
		m.SmartAttempt = 1
		s.selectCandidates(m, []C.Proxy{a, b}, true)
		s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
		for i := 0; i < 28; i++ {
			now := time.Now().Add(time.Duration(i-28) * 5 * time.Second)
			for _, p := range []C.Proxy{a, b} {
				ms := int64(110)
				d := smartDelivery{EndpointID: routeID(p), business: "web", Network: "tcp", Outcome: "response", FirstResponseMS: &ms, started: now.Add(-time.Second)}
				if p.Name() == a.Name() {
					if slowOnly {
						ms = 900
					} else if i%6 == 0 {
						d.Outcome = "no_response"
						d.FirstResponseMS = nil
					}
				}
				s.businessHealth().deliveryResult(&d, now)
			}
		}
		c, err := s.DialContext(t.Context(), m)
		require.NoError(t, err)
		requireTCPContractPayload(t, c, "steady")
	}
}

func TestDeliveryHistoryAgesUnderLoad(t *testing.T) {
	var h serviceHistory
	now := time.Now()
	for i := 0; i < 180; i++ {
		h.observe(&smartDelivery{Outcome: "response"}, now.Add(-16*time.Minute))
	}
	for i := 0; i < 20; i++ {
		at := now.Add(time.Duration(i-20) * time.Second)
		d := smartDelivery{Outcome: "response", started: at}
		if i%5 == 0 {
			d.Outcome = "no_response"
		}
		h.observe(&d, at)
	}
	require.Greater(t, h.estimate(now).risk, .15)
}
func TestDeliveryVideoTransientDip(t *testing.T) {
	var q streamSample
	now := time.Now()
	for i := 0; i < 2; i++ {
		q.observe(true, now, 10000, 58<<20, 2<<20, false, 0)
	}
	for i := 0; i < 3; i++ {
		require.NotEqual(t, "media_slow", q.observe(true, now, 10000, 59<<20, 100<<10, false, 0))
	}
}

func TestDeliveryUDPReplyEvidence(t *testing.T) {
	a := smartUDPTestProxy{name: "a", udp: true}
	b := smartUDPTestProxy{name: "b", udp: true}
	all := []C.Proxy{a, b}
	s := smartUDPTestGroup(t, all...)
	m := fallbackMetadata()
	m.NetWork = C.UDP
	m.Host = "web.example"
	now := time.Now()
	report := func(offset int, up, down int64) {
		start := now.Add(time.Duration(offset) * time.Second)
		d := &smartDelivery{Network: "udp", business: businessScope(m), EndpointID: routeID(a), Outcome: "unobserved", Uploaded: up, Downloaded: down, started: start}
		d.written.Store(start)
		if down > 0 {
			d.Outcome = "response"
			ms := int64(100)
			d.FirstResponseMS = &ms
		}
		s.streamResult(d, start.Add(3*time.Second))
	}
	paths := func(pool []C.Proxy) []C.Proxy { return s.streamCandidates(m, all, pool, now.Add(15*time.Second)) }
	report(0, 100, 0)
	report(4, 3000, 0)
	report(5, 3000, 0)
	requireDeliveryPaths(t, all, paths(all))
	report(8, 4800, 0)
	requireDeliveryPaths(t, all[1:], paths(all))
	requireDeliveryPaths(t, all[:1], paths(all[:1]))
	m.SmartBusiness = "other"
	requireDeliveryPaths(t, all, paths(all))
	m.SmartBusiness = ""
	report(1, 4000, 50)
	requireDeliveryPaths(t, all[1:], paths(all))
	report(12, 3000, 50)
	requireDeliveryPaths(t, all, paths(all))
}

func TestDeliveryRaceLoad(t *testing.T) {
	var load tcpRaceLoad
	m := fallbackMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.1")
	m.SmartBusiness = "a"
	var releases []func()
	for i := 0; i < 10; i++ {
		busy, leave := load.enter(m)
		require.Equal(t, i >= 8, busy != nil)
		releases = append(releases, leave)
	}
	m.SmartBusiness = "b"
	busy, leave := load.enter(m)
	require.Nil(t, busy)
	leave()
	m.SmartBusiness = "a"
	m.SrcIP = netip.MustParseAddr("192.0.2.2")
	busy, leave = load.enter(m)
	require.Nil(t, busy)
	leave()
	for _, leave := range releases {
		leave()
	}
	require.Empty(t, load.active)
}

func TestDeliveryBusyRaceCancellation(t *testing.T) {

	var pool []C.Proxy
	for _, name := range []string{"one", "two", "three"} {
		pool = append(pool, tcpContractExit(name, func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {

			<-ctx.Done()
			return nil, ctx.Err()
		}))
	}
	s := newTCPContractGroup(t, pool...)
	m := fallbackMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.7")
	for i := 0; i < 8; i++ {
		_, leave := s.races.enter(m)
		defer leave()
	}
	for _, retry := range []bool{false, true} {
		timeout := 300 * time.Millisecond
		if retry {
			timeout = 1300 * time.Millisecond
			m.SmartAttempt = 1
		}
		ctx, cancel := context.WithTimeout(smartexternal.WithRequest(t.Context()), timeout)
		choice := smartExternalChoice{audit: map[string]int{}}
		members := s.GetProxies(false)
		out := s.raceTCPDial(ctx, m, members, members, members, []smartTCPDialStage{{end: 3}}, true, &choice)
		if retry {
			require.ErrorIs(t, out.err, errSmartRetryBudget)
			require.NoError(t, ctx.Err())
			m.SmartAttempt = 2
			requireDeliveryPaths(t, members[2:], s.retryPool(ctx, m, members))
		} else {
			require.ErrorIs(t, out.err, context.DeadlineExceeded)
		}
		cancel()
		require.Len(t, out.attempted, 2)
		require.Equal(t, 1, choice.audit["limited_race"])
		require.Equal(t, 8, s.races.active[tcpRaceKey{m.SrcIP, businessScope(m)}].count)
	}
}

func TestDeliveryPendingSpread(t *testing.T) {
	a := contractEchoProxy(t, "cached")
	b := contractEchoProxy(t, "peer")
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	m.SmartAttempt = 1
	all := []C.Proxy{a, b}
	s.selectCandidates(m, all, true)
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
	dial := func(scope string) C.Conn {
		meta := m.Clone()
		meta.SmartBusiness = scope
		c, err := s.DialContext(t.Context(), meta)
		require.NoError(t, err)
		t.Cleanup(func() { c.Close() })
		return c
	}
	held := make([]C.Conn, 8)
	for i := range held {
		held[i] = dial("web")
	}
	requireTCPContractPayload(t, dial("web"), "cached")
	ms := int64(100)
	for i := 0; i < 4; i++ {
		d := smartDelivery{EndpointID: routeID(b), business: "web", Network: "tcp", Outcome: "response", FirstResponseMS: &ms, started: time.Now()}
		s.businessHealth().deliveryResult(&d, time.Now())
	}
	requireTCPContractPayload(t, dial("other"), "cached")
	requireTCPContractPayload(t, dial("web"), "peer")
	// A first read frees capacity even if the connection stays open.
	buf := make([]byte, 12)
	_, err := held[0].Read(buf)
	require.NoError(t, err)
	requireTCPContractPayload(t, dial("web"), "cached")
	held[1].Close()
	requireTCPContractPayload(t, dial("web"), "cached")
}

type replyPacket struct{ streamPacket }

func (replyPacket) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (replyPacket) ReadFrom(p []byte) (int, net.Addr, error) {
	return copy(p, []byte{1}), &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443}, nil
}

func TestDeliveryLiveMediaReply(t *testing.T) {
	a := smartUDPTestProxy{name: "a", udp: true}
	s := smartUDPTestGroup(t, a)
	m := &C.Metadata{Host: "v.googlevideo.com", NetWork: C.UDP, DstPort: 443}
	key := streamKey{streamScope(m), routeID(a), C.UDP}
	now := time.Now()
	s.streams().Set(key, streamStatus{pendingUntil: now.Add(3 * time.Second)})
	d := &smartDelivery{Network: "udp", started: now, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
	pc := s.wrapPacketConn(replyPacket{streamPacket{node: "a"}}, a, m, 12, nil, d)
	defer pc.Close()
	_, err := pc.WriteTo([]byte{1}, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443})
	require.NoError(t, err)
	v, _ := s.streams().Get(key)
	require.Zero(t, v.score(time.Now()))
	_, _, err = pc.ReadFrom(make([]byte, 4))
	require.NoError(t, err)
	v, _ = s.streams().Get(key)
	require.Equal(t, .2, v.score(time.Now()))
	require.Nil(t, v.dials)
}

func TestDeliveryBurstIsolation(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "first"), "a", "hop", 10}
	alias := adaptiveExit{contractEchoProxy(t, "alias"), "a", "hop", 10}
	shared := adaptiveExit{contractEchoProxy(t, "shared"), "shared", "hop", 10}
	slow := adaptiveExit{contractEchoProxy(t, "slow"), "slow", "other", 10}
	b := adaptiveExit{contractEchoProxy(t, "second"), "b", "different", 10}
	all := []C.Proxy{a, alias, shared, slow, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "burst"
	h := s.businessHealth()
	for _, p := range all {
		ms := int64(90)
		if p.Name() == "slow" {
			ms = 1250
		}
		for i := 0; i < 4; i++ {
			h.deliveryResult(&smartDelivery{EndpointID: routeID(p), business: "burst", Network: "tcp", Outcome: "response", FirstResponseMS: &ms, started: time.Now()}, time.Now())
		}
	}
	const count = 60
	tickets := make(chan *pendingDelivery, count)
	for i := 0; i < count; i++ {
		go func() {
			ticket, _, _ := s.reserveDelivery(t.Context(), m.Clone(), all, all, a)
			tickets <- ticket
		}()
	}
	var held []*pendingDelivery
	for i := 0; i < count; i++ {
		held = append(held, <-tickets)
	}
	require.Equal(t, map[deliveryKey]int{{id: "a", service: "burst"}: 30, {id: "b", service: "burst"}: 30}, h.pending)
	for _, ticket := range held {
		ticket.handoff("fallback")
		ticket.release()
		ticket.expire()
	}
	require.Empty(t, h.pending)
}

func TestDeliveryStaleMediaReply(t *testing.T) {
	now := time.Now()
	v := streamStatus{lastIssue: now, pendingUntil: now.Add(time.Second)}
	v.mediaReply(now.Add(-time.Second), now.Add(time.Second))
	require.Zero(t, v.replyUntil)
	require.False(t, v.pendingUntil.IsZero())
	v.lastMiss = now.Add(time.Second)
	v.mediaReply(now, now.Add(2*time.Second))
	require.Zero(t, v.replyUntil)
	v.mediaReply(now.Add(2*time.Second), now.Add(3*time.Second))
	require.Zero(t, v.pendingUntil)
	require.Zero(t, v.lastMiss)
	require.True(t, v.unreliable(now.Add(4*time.Second)))
}

func TestDeliverySpreadCost(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "primary"), "a", "", 10}
	b := adaptiveExit{contractEchoProxy(t, "slow"), "b", "", 10}
	c := adaptiveExit{contractEchoProxy(t, "fast"), "c", "", 10}
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	h := s.businessHealth()
	for _, sample := range []struct {
		id          string
		dial, reply int64
	}{{"b", 200, 66}, {"c", 30, 79}} {
		for i := 0; i < 4; i++ {
			h.deliveryResult(&smartDelivery{EndpointID: sample.id, business: "web", Network: "tcp", Outcome: "response", TCPDialMS: sample.dial, FirstResponseMS: &sample.reply, started: time.Now()}, time.Now())
		}
	}
	for i := 0; i < pendingThreshold; i++ {
		ticket, _, _ := s.reserveDelivery(t.Context(), m, all, all, a)
		defer ticket.release()
	}
	for _, want := range []string{"c", "c", "b"} {
		ticket, p, _ := s.reserveDelivery(t.Context(), m, all, all, a)
		defer ticket.release()
		require.NotNil(t, p)
		require.Equal(t, want, routeID(p))
	}
}

func TestDeliveryTerminationObservation(t *testing.T) {
	now := time.Now()
	m := &C.Metadata{Host: "example.org", DstPort: 443}
	observe := func(outcome string) *smartDelivery {
		d := &smartDelivery{Outcome: outcome}
		d.written.Store(now.Add(-3 * time.Second))
		d.observeTermination(m, now)
		return d
	}
	silent := observe("no_response")
	require.EqualValues(t, 3000, *silent.UnansweredMS)
	require.NotEmpty(t, silent.TargetTag)
	require.NotContains(t, silent.TargetTag, m.Host)
	require.Empty(t, observe("response").TargetTag)
	m.Host = "EXAMPLE.ORG."
	require.Equal(t, silent.TargetTag, observe("unobserved").TargetTag)
	m.DstPort = 80
	require.NotEqual(t, silent.TargetTag, observe("transport_error").TargetTag)
}

func TestDeliveryBusyHeadStart(t *testing.T) {
	a := tcpContractExit("slow", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) { <-ctx.Done(); return nil, ctx.Err() })
	b := contractEchoProxy(t, "peer")
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.7")
	for i := 0; i < 8; i++ {
		_, leave := s.races.enter(m)
		defer leave()
		s.noteConnect(a, 50)
	}
	all := s.GetProxies(false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	choice := smartExternalChoice{audit: map[string]int{}}
	start := time.Now()
	out := s.raceTCPDial(ctx, m, all, all, all, []smartTCPDialStage{{end: 1, wait: s.hedgeDelay(m, a)}, {begin: 1, end: 2}}, true, &choice)
	require.NoError(t, out.err)
	defer out.conn.Close()
	require.Equal(t, "peer", out.proxy.Name())
	require.Less(t, time.Since(start), 500*time.Millisecond)
}

func TestDeliverySpreadPeers(t *testing.T) {
	all := []C.Proxy{contractEchoProxy(t, "primary"), contractEchoProxy(t, "fast"), contractEchoProxy(t, "peer")}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	for i, p := range all {
		ms := int64(190 + i*5)
		for j := 0; j < 16; j++ {
			s.businessHealth().deliveryResult(&smartDelivery{Network: "tcp", EndpointID: routeID(p), business: "web", Outcome: "response", FirstResponseMS: &ms, started: time.Now()}, time.Now())
		}
	}
	for i := 0; i < pendingThreshold; i++ {
		ticket, _, _ := s.reserveDelivery(t.Context(), m, all, all, all[0])
		defer ticket.release()
	}
	for _, want := range []string{"fast", "peer"} {
		ticket, p, _ := s.reserveDelivery(t.Context(), m, all, all, all[0])
		defer ticket.release()
		require.NotNil(t, p)
		require.Equal(t, want, p.Name())
	}
}

func TestDeliveryBusyBudget(t *testing.T) {
	for _, mode := range []string{"primary", "canceled", "released", "failed"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{})
			ready := make(chan struct{})
			backup := make(chan struct{}, 1)
			a := tcpContractExit("first", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				close(started)
				select {
				case <-ready:
					if mode == "failed" {
						return nil, net.ErrClosed
					}
					return tcpContractConn("first"), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			b := tcpContractExit("backup", func(context.Context, *C.Metadata) (C.Conn, error) {
				backup <- struct{}{}
				return tcpContractConn("backup"), nil
			})
			s := newTCPContractGroup(t, a, b)
			m := fallbackMetadata()
			m.SrcIP = netip.MustParseAddr("192.0.2.7")
			var slots chan struct{}
			for i := 0; i < 9; i++ {
				ch, leave := s.races.enter(m)
				defer leave()
				slots = ch
			}
			require.Equal(t, busyBackupSlots, cap(slots))
			for i := 0; i < cap(slots); i++ {
				slots <- struct{}{}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			all := s.GetProxies(false)
			choice := smartExternalChoice{audit: map[string]int{}}
			done := make(chan smartTCPDialOutcome, 1)
			go func() {
				done <- s.raceTCPDial(ctx, m, all, all, all, []smartTCPDialStage{{end: 1, wait: time.Millisecond}, {begin: 1, end: 2}}, true, &choice)
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("primary blocked by backup budget")
			}
			select {
			case <-backup:
				t.Fatal("budget exceeded")
			case <-time.After(30 * time.Millisecond):
			}
			want := cap(slots)
			switch mode {
			case "canceled":
				cancel()
			case "released":
				<-slots
				want--
			default:
				close(ready)
			}
			out := <-done
			require.Len(t, slots, want)
			if mode == "canceled" {
				require.ErrorIs(t, out.err, context.Canceled)
				return
			}
			require.NoError(t, out.err)
			defer out.conn.Close()
			if mode == "primary" {
				require.Equal(t, "first", out.proxy.Name())
				require.Empty(t, backup)
				return
			}
			require.Equal(t, "backup", out.proxy.Name())
			if mode == "released" {
				require.Positive(t, choice.audit["backup_queue_ms"])
			}
		})
	}
}

func TestPlainUDPRepeatedSilence(t *testing.T) {
	a, b := smartUDPTestProxy{name: "bad", udp: true}, smartUDPTestProxy{name: "ok", udp: true}
	all := []C.Proxy{a, b}
	s := smartUDPTestGroup(t, all...)
	m := fallbackMetadata()
	m.NetWork = C.UDP
	m.SmartBusiness = "test"
	now := time.Now()
	record := func(at time.Time, host string, reply bool) string {
		m.Host = host
		d := &smartDelivery{Network: "udp", business: m.SmartBusiness, EndpointID: routeID(a), Outcome: "unobserved", Uploaded: 2400, started: at.Add(-3 * time.Second)}
		d.written.Store(d.started)
		if reply {
			ms := int64(80)
			d.Outcome = "response"
			d.FirstResponseMS = &ms
			d.Downloaded = 100
		}
		d.applyFeedback(s, m, at)
		return d.HealthAction
	}
	for i := 3; i > 0; i-- {
		require.Equal(t, "udp_miss", record(now.Add(-time.Duration(i)*3*time.Minute), "a.example", false))
	}
	require.Equal(t, "udp_path_avoid", record(now, "b.example", false))
	paths := func(at time.Time) []C.Proxy { return s.streamCandidates(m, all, all, at) }
	requireDeliveryPaths(t, all[1:], paths(now.Add(2*time.Minute)))
	requireDeliveryPaths(t, all[:1], s.streamCandidates(m, all, all[:1], now.Add(time.Minute)))
	require.Empty(t, record(now.Add(time.Second), "b.example", true))
	requireDeliveryPaths(t, all[1:], paths(now.Add(4*time.Minute)))
	trial := now.Add(6 * time.Minute)
	requireDeliveryPaths(t, all, paths(trial))
	requireDeliveryPaths(t, all[1:], paths(trial.Add(time.Second)))
	require.Equal(t, "udp_path_recovered", record(trial.Add(4*time.Second), "c.example", true))
	requireDeliveryPaths(t, all, paths(trial.Add(5*time.Second)))
}

func TestSegmentDeliveryRanking(t *testing.T) {
	a, b := contractEchoProxy(t, "cold"), contractEchoProxy(t, "steady")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "v.googlevideo.com"
	now := time.Now()
	ms := int64(150)
	key := streamKey{streamScope(m), routeID(b), C.TCP}
	observe := func(at time.Time) {
		d := &smartDelivery{Network: "tcp", stream: key.scope, EndpointID: key.id, Outcome: "response", FirstResponseMS: &ms, Downloaded: 1536 << 10, Uploaded: 2000, started: at.Add(-2500 * time.Millisecond), LifetimeMS: 2500}
		s.streamResult(d, at)
	}
	for i := 0; i < 4; i++ {
		observe(now.Add(-8 * time.Second))
	}
	_, changed := s.preferStream(m, all, all[:1], true)
	require.False(t, changed)
	observe(now.Add(-4 * time.Second))
	observe(now)
	picks, changed := s.preferStream(m, all, all[:1], true)
	require.True(t, changed)
	require.Equal(t, b.Name(), picks[0].Name())
	v, _ := s.streams().Get(key)
	require.Zero(t, v.score(now))
	audit := map[string]int{}
	require.Zero(t, s.mediaTCPWait(t.Context(), m, b, audit))
	require.Positive(t, audit["media_segment_x100"])
	rank, _ := s.streamRank(key, now.Add(4*time.Minute))
	require.Zero(t, rank)
	v.issue(now, now)
	s.streams().Set(key, v)
	_, changed = s.preferStream(m, all, all[:1], true)
	require.False(t, changed)
}

func TestPlainUDPLowUploadStillCounts(t *testing.T) {
	a := smartUDPTestProxy{name: "bad", udp: true}
	b := smartUDPTestProxy{name: "good", udp: true}
	s := smartUDPTestGroup(t, a, b)
	m := fallbackMetadata()
	m.NetWork = C.UDP
	m.SmartBusiness = "google"
	now := time.Now()
	record := func(at time.Time, host string, uploaded int64) string {
		m.Host = host
		d := &smartDelivery{Network: "udp", business: m.SmartBusiness, EndpointID: routeID(a), Outcome: "unobserved", Uploaded: uploaded, started: at.Add(-3 * time.Second)}
		d.written.Store(d.started)
		d.applyFeedback(s, m, at)
		return d.HealthAction
	}
	require.Equal(t, "udp_miss", record(now.Add(-6*time.Minute), "one.example", 1200))
	require.Equal(t, "udp_miss", record(now.Add(-3*time.Minute), "two.example", 1200))
	require.Equal(t, "udp_path_avoid", record(now, "three.example", 1200))
	require.NotEmpty(t, s.streamCandidates(m, []C.Proxy{a, b}, []C.Proxy{a, b}, now.Add(time.Second)))
}

func TestPlainUDPProbationBoundaries(t *testing.T) {
	s := smartUDPTestGroup(t)
	now := time.Now()
	var u udpSilence
	require.False(t, u.note("a", now.Add(-34*time.Minute)))
	require.False(t, u.note("b", now.Add(-4*time.Minute)))
	require.False(t, u.note("c", now.Add(-2*time.Minute)))
	require.True(t, u.note("b", now))
	key := streamKey{"udp:service", "route", C.UDP}
	s.streams().Set(key, streamStatus{silence: u})
	results := make(chan bool, 16)
	for i := 0; i < cap(results); i++ {
		go func() { results <- s.admitUDPTrial(key, now.Add(time.Minute)) }()
	}
	granted := 0
	for i := 0; i < cap(results); i++ {
		if <-results {
			granted++
		}
	}
	require.Equal(t, 1, granted)
	require.True(t, s.admitUDPTrial(key, now.Add(2*time.Minute)))
	require.True(t, u.note("c", now.Add(29*time.Minute)))
	require.True(t, u.restricted(now.Add(31*time.Minute)))
	require.False(t, u.restricted(now.Add(time.Hour)))
}
