package outboundgroup

import (
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestSmartRepeatedTransferReset(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "a"), "route-a", "hop", 1}
	alias := adaptiveExit{contractEchoProxy(t, "alias"), "route-a", "hop", 1}
	b := adaptiveExit{contractEchoProxy(t, "b"), "route-b", "hop", 1}
	all := []C.Proxy{a, alias, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "GitHub"
	now := time.Now()
	at := func(sec int) time.Time { return now.Add(time.Duration(sec) * time.Second) }
	feed := func(start, end int, kib int64, outcome, kind string) string {
		d := smartDelivery{Network: "tcp", business: m.SmartBusiness, EndpointID: routeID(a), hop: "hop", Outcome: outcome, ErrorClass: kind, Downloaded: kib << 10, started: at(start)}
		return s.businessHealth().deliveryResult(&d, at(end))
	}
	candidates := func(sec int) []C.Proxy { return s.deliveryCandidates(m, all, all, at(sec)) }
	require.Empty(t, feed(0, 117, 14904, "response_then_error", "reset"))
	require.Empty(t, feed(1, 154, 14905, "response_then_error", "reset"), "overlap")
	require.Empty(t, feed(155, 156, 8, "response", ""))
	requireDeliveryPaths(t, all, candidates(157))
	require.Equal(t, "download_size_avoid", feed(160, 192, 14683, "response_then_error", "reset"))
	requireDeliveryPaths(t, all[2:], candidates(193))
	requireDeliveryPaths(t, all[:1], s.deliveryCandidates(m, all, all[:1], at(194)))
	m.SmartBusiness = "Other"
	requireDeliveryPaths(t, all, candidates(195))
	m.SmartBusiness = "GitHub"
	require.Empty(t, feed(200, 201, 8, "response", ""))
	requireDeliveryPaths(t, all[2:], candidates(202))
	requireDeliveryPaths(t, []C.Proxy{a, b}, candidates(493))
	requireDeliveryPaths(t, all[2:], candidates(494))
	require.Empty(t, feed(493, 495, 8, "response", ""))
	requireDeliveryPaths(t, all[2:], candidates(496))
	require.Equal(t, "download_recovered", feed(493, 510, 21000, "response", ""))
	requireDeliveryPaths(t, all, candidates(511))
}

func TestSmartDownloadResetInvalidatesWinner(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{a})
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	for i, size := range []int64{5, 10, 19} {
		d := smartDelivery{Network: "tcp", business: businessScope(m), EndpointID: routeID(a), Outcome: "response_then_error", ErrorClass: "reset", Downloaded: size << 20, started: time.Now(), winner: winner, cacheKey: key}
		d.report(s, m)
		require.Equal(t, i == 2, d.CacheInvalidated)
		if i == 2 {
			require.Equal(t, "download_reset_avoid", d.HealthAction)
		}
	}
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "b")
}

func TestSmartDownloadEvidenceBoundaries(t *testing.T) {
	now := time.Now()
	h := &smartDialHealth{}
	d := smartDelivery{Network: "tcp", business: "files", EndpointID: "a", Downloaded: 5 << 20, Outcome: "response_then_error"}
	add := func(kind string, after time.Duration) string {
		now = now.Add(after)
		d.ErrorClass = kind
		d.started = now.Add(-time.Second)
		return h.deliveryResult(&d, now)
	}
	require.Empty(t, add("closed_pipe", time.Minute))
	require.Empty(t, add("reset", time.Minute))
	require.Empty(t, add("reset", 16*time.Minute))
	d.RequestID = "same"
	require.Equal(t, "download_size_avoid", add("reset", time.Minute))
	require.Empty(t, add("reset", 6*time.Minute))
	d.RequestID = "next"
	d.Downloaded = 9 << 20
	require.Equal(t, "download_reset_avoid", add("reset", time.Minute))
	require.Empty(t, add("reset", time.Minute))
}
