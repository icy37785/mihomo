package outboundgroup

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	quic "github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

func TestDeliveryHandshakeTimeout(t *testing.T) {
	for _, tc := range []struct {
		err    error
		failed bool
	}{
		{fmt.Errorf("write: %w", &quic.IdleTimeoutError{}), true},
		{net.ErrClosed, false}, {context.Canceled, false},
	} {
		a, b := contractEchoProxy(t, "cached"), contractEchoProxy(t, "peer")
		s := newTCPContractGroup(t, a, b)
		m := fallbackMetadata()
		m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
		s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
		c, err := s.DialContext(t.Context(), m)
		require.NoError(t, err)
		defer c.Close()
		o, ok := N.FindUpstream[interface{ HandshakeFailed(*C.Metadata, error) }](c, nil)
		require.True(t, ok)
		o.HandshakeFailed(m, tc.err)
		w, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
		require.Equal(t, tc.failed, len(w) == 0, "error %v", tc.err)
		if tc.failed {
			require.Equal(t, "timeout", deliveryErrorClass(tc.err))
			next, err := s.DialContext(t.Context(), m)
			require.NoError(t, err)
			requireTCPContractPayload(t, next, "peer")
		}
	}
}

func TestDeliveryDialCost(t *testing.T) {
	a, b := contractEchoProxy(t, "slow"), contractEchoProxy(t, "fast")
	first := contractEchoProxy(t, "first")
	all := []C.Proxy{a, b, first}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	for _, p := range all[:2] {
		dial, elapsed := int64(540), int64(540)
		if p.Name() == b.Name() {
			dial, elapsed = 80, 940
		}
		for i := 0; i < 18; i++ {
			ms := int64(90)
			d := &smartDelivery{Network: "tcp", SelectionMS: elapsed, FirstResponseMS: &ms, Outcome: "response", started: time.Now()}
			c := s.wrapTCPConn(tcpContractConn(p.Name()), p, m, dial, nil, d)
			s.businessHealth().deliveryResult(d, time.Now())
			c.Close()
		}
	}
	preferred := s.planDelivery(t.Context(), m, all, all, a).preferred
	require.NotNil(t, preferred)
	require.Equal(t, "fast", preferred.Name())
	eligible := map[string]C.Proxy{"slow": a, "fast": b}
	got := s.distinctAlternates(t.Context(), m, all, all, first, &smartExternalChoice{}, eligible, all)
	requireDeliveryPaths(t, []C.Proxy{b, a}, got)
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, b).preferred)
}

func TestDeliveryTargetSilence(t *testing.T) {
	s := newTCPContractGroup(t)
	m := &C.Metadata{Host: "target.example", DstPort: 443, SmartBusiness: "web"}
	seq := 0
	send := func(id, via, host, out string) *smartDelivery {
		seq++
		m.Host = host
		d := &smartDelivery{Network: "tcp", EndpointID: id, Node: id, hop: via, business: "web", Outcome: out, started: time.Now(), RequestID: fmt.Sprint(seq)}
		if out == "response" {
			ms := int64(100)
			d.FirstResponseMS = &ms
		}
		d.report(s, m)
		return d
	}
	const target = "target.example"
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		for i := 0; i < 8; i++ {
			send(id, "", "ok.example", "response")
		}
	}
	for _, id := range []string{"a", "b", "c"} {
		miss := send(id, "shared", target, "no_response")
		require.NotEqual(t, "target_silence", miss.HealthAction)
		if id != "a" {
			require.Equal(t, "shared_path", miss.TargetEvidence)
		}
	}
	require.NotEqual(t, "target_silence", send("d", "next", target, "no_response").HealthAction)
	limited := send("e", "third", target, "no_response")
	require.Equal(t, "target_silence", limited.HealthAction)
	require.True(t, limited.SampleLimited)
	require.Equal(t, "confirmed", limited.TargetEvidence)
	require.False(t, send("a", "shared", "other.example", "no_response").SampleLimited)
	send("a", "shared", target, "response")
	require.False(t, send("a", "shared", target, "no_response").SampleLimited)
}

func TestDeliveryTargetSilenceWindow(t *testing.T) {
	h := newTCPContractGroup(t).businessHealth()
	m := &C.Metadata{Host: "target.example", DstPort: 443}
	now := time.Now()
	ms := int64(80)
	for _, id := range []string{"a", "b", "c"} {
		for i := 0; i < 4; i++ {
			h.deliveryResult(&smartDelivery{Network: "tcp", EndpointID: id, business: "web", Outcome: "response", FirstResponseMS: &ms, started: now}, now)
		}
	}
	miss := func(id, request string, age time.Duration) bool {
		return h.targetSilence(&smartDelivery{EndpointID: id, Node: id, RequestID: request, business: "web", Outcome: "no_response"}, m, now.Add(age))
	}
	require.False(t, miss("unknown", "0", 0))
	require.False(t, miss("a", "1", 0))
	require.False(t, miss("b", "1", 0))
	require.False(t, miss("c", "2", 0))
	require.True(t, miss("b", "3", time.Minute))
	h.targetSilence(&smartDelivery{Outcome: "response", business: "web", started: now}, m, now.Add(2*time.Minute))
	require.True(t, miss("c", "4", 9*time.Minute))
	require.False(t, miss("a", "5", 10*time.Minute))
}

func TestDeliverySpreadTail(t *testing.T) {
	a, b := contractEchoProxy(t, "primary"), contractEchoProxy(t, "bursty")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	for i := 0; i < 20; i++ {
		for _, p := range all {
			ms := int64(180)
			if p.Name() == b.Name() {
				ms = 60
				if i%5 == 0 {
					ms = 1200
				}
			}
			d := smartDelivery{Network: "tcp", EndpointID: routeID(p), business: "web", Outcome: "response", FirstResponseMS: &ms, started: time.Now()}
			s.businessHealth().deliveryResult(&d, time.Now())
		}
	}
	for i := 0; i <= pendingThreshold; i++ {
		ticket, p, _ := s.reserveDelivery(t.Context(), m, all, all, a)
		defer ticket.release()
		require.Nil(t, p, "do not offload to a peer with frequent one-second stalls")
	}
}

func TestDeliverySpreadThresholds(t *testing.T) {
	primary := deliveryEstimate{replies: 20, cost: 140}
	peer := deliveryEstimate{replies: 20, cost: 290}
	require.False(t, peer.canOffloadFrom(primary))
	peer.cost = 240
	require.True(t, peer.canOffloadFrom(primary))
	peer.slowRate = .1
	require.False(t, peer.canOffloadFrom(primary))
	primary.slowRate = .2
	require.True(t, peer.canOffloadFrom(primary))
}
