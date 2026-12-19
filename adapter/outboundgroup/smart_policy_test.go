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
		q.observe(true, now, 10000, 58<<20, 2<<20, false)
	}
	for i := 0; i < 3; i++ {
		require.NotEqual(t, "media_slow", q.observe(true, now, 10000, 59<<20, 100<<10, false))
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
		require.Equal(t, i >= 8, busy)
		releases = append(releases, leave)
	}
	m.SmartBusiness = "b"
	busy, leave := load.enter(m)
	require.False(t, busy)
	leave()
	m.SmartBusiness = "a"
	m.SrcIP = netip.MustParseAddr("192.0.2.2")
	busy, leave = load.enter(m)
	require.False(t, busy)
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
		require.Equal(t, 8, s.races.active[tcpRaceKey{m.SrcIP, businessScope(m)}])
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
		id               string
		selection, reply int64
	}{{"b", 200, 66}, {"c", 30, 79}} {
		for i := 0; i < 4; i++ {
			h.deliveryResult(&smartDelivery{EndpointID: sample.id, business: "web", Network: "tcp", Outcome: "response", SelectionMS: sample.selection, FirstResponseMS: &sample.reply, started: time.Now()}, time.Now())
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
