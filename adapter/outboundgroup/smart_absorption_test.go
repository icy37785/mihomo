package outboundgroup

import (
	"context"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func TestSmartExternalTrialDeliversAndPreservesNativeWinner(t *testing.T) {
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	t.Cleanup(func() {
		C.SetHomeDir(home)
		smartexternal.Default.ResetConfiguration()
		_, _ = smartexternal.Default.ReloadPolicy()
	})
	require.NoError(t, os.WriteFile(C.Path.Resolve("smart-external-rewards-applied.json"), []byte("true"), 0600))
	_, err := smartexternal.Default.ReloadPolicy()
	require.NoError(t, err)
	smartexternal.Default.ResetConfiguration()
	identity := smartexternal.Default.Identity()

	first := tcpContractExit("first", func(context.Context, *C.Metadata) (C.Conn, error) {
		return tcpContractConn("first"), nil
	})
	var trials int
	challenger := tcpContractExit("challenger", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		trials++
		if trials == 2 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return tcpContractConn("challenger"), nil
	})
	s := newTCPContractGroup(t, first, challenger)
	s.preserveActiveConnections = true
	m := auditMetadata()
	m.Type = C.TUN
	m.SrcIP = netip.MustParseAddr("192.0.2.11")
	m.ObservationConfigurationID = identity.ConfigurationID
	key := s.unwrapKey(m)
	require.True(t, s.store.CommitTCPWinner(s.Name(), s.configName, key, nil, first.Name(), time.Now(), nil))
	original, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.NoError(t, smartexternal.Default.Replace(smartexternal.Snapshot{
		SchemaVersion: 1, Model: smartexternal.RelativeModel, Mode: "apply",
		Identity: identity, Revision: 1, AsOf: time.Now(),
	}, time.Now()))
	for i := 1; i <= 20; i++ {
		func() {
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			conn, err := s.DialContext(smartexternal.WithRequest(ctx), m.Clone())
			require.NoError(t, err)
			want := first.Name()
			if i == 10 {
				want = challenger.Name()
			}
			requireTCPContractPayload(t, conn, want)
			current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
			require.Len(t, current, 1)
			require.True(t, &current[0] == &original[0], "trial replaced ordinary winner")
		}()
	}
	require.Equal(t, 2, trials)

	now := time.Now()
	snapshot := smartexternal.Snapshot{
		SchemaVersion: 1, Model: smartexternal.RelativeModel, Mode: "apply",
		Identity: identity, Revision: 2, BaseRevision: 1, AsOf: now,
		Entries: []smartexternal.Entry{{
			ID: "proof", SourceIP: m.SrcIP.String(), Service: "example.org", Network: "tcp",
			AddressFamily: "unknown", Chains: []string{challenger.Name(), s.Name()}, Hosts: []string{m.Host},
			Points: .5, RawPoints: .5, EvidenceStart: now.Add(-time.Second),
			EvidenceAt: now, ExpiresAt: now.Add(smartexternal.Lifetime),
		}},
	}
	require.NoError(t, smartexternal.Default.Replace(snapshot, now))
	conn, err := s.DialContext(smartexternal.WithRequest(t.Context()), m.Clone())
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, challenger.Name())

	otherClient := m.Clone()
	otherClient.SrcIP = netip.MustParseAddr("192.0.2.12")
	conn, err = s.DialContext(smartexternal.WithRequest(t.Context()), otherClient)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, first.Name())
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.True(t, &current[0] == &original[0])
}

func TestSmartDownloadDegradationKeepsNewWinnerAndOtherStreams(t *testing.T) {
	first := smartUDPTestProxy{name: "first"}
	second := smartUDPTestProxy{name: "second"}
	s := newTCPContractGroup(t, first, second)
	s.preserveActiveConnections = true
	s.downloadCooldown = newSmartDownloadCooldown()
	m := auditMetadata()
	m.Type = C.TUN
	m.Host = "video.hls.ttvnw.net"
	m.SrcIP = netip.MustParseAddr("192.0.2.11")
	m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID

	newTracker := func(m *C.Metadata) statistic.Tracker {
		conn, peer := net.Pipe()
		t.Cleanup(func() { _ = peer.Close() })
		c := outbound.NewConn(conn, outbound.NewBase(outbound.BaseOption{Name: first.Name(), Type: C.Compatible}))
		c.AppendToChains(s)
		tracker := statistic.NewTCPTracker(c, statistic.DefaultManager, m, nil, 0, 0, true)
		t.Cleanup(func() { _ = tracker.Close() })
		return tracker
	}
	affected := newTracker(m)
	other := newTracker(m.Clone())
	key := s.unwrapKey(m)
	old := s.store.PublishTCPWinner(s.Name(), s.configName, key, nil, first.Name(), time.Now(), nil)
	require.NotEmpty(t, old)
	replacement := s.store.PublishTCPWinner(s.Name(), s.configName, key, old, second.Name(), time.Now(), nil)
	require.NotEmpty(t, replacement)

	o := smartDownloadObserver{group: s, proxy: first, winner: old}
	for i := 1; i <= 9; i++ {
		total := int64(32 * 1024)
		if i <= 3 {
			total = 256 * 1024
		}
		affected.Info().DownloadTotal.Add(total)
		o.observe(affected, affected.Info().Start.Add(time.Duration(i)*time.Second), false)
	}
	require.Nil(t, statistic.DefaultManager.Get(affected.ID()))
	require.NotNil(t, statistic.DefaultManager.Get(other.ID()))
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Len(t, current, 1)
	require.True(t, &current[0] == &replacement[0])
	require.Equal(t, []C.Proxy{second}, s.downloadCandidates(m, s.GetProxies(false)))
	unrelated := m.Clone()
	unrelated.Host = "other.hls.ttvnw.net"
	require.Len(t, s.downloadCandidates(unrelated, s.GetProxies(false)), 2)
}

func TestSmartUDPLateReplyAfterObservation(t *testing.T) {
	remote, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer remote.Close()
	local, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer local.Close()
	require.NoError(t, local.SetDeadline(time.Now().Add(2*time.Second)))
	require.NoError(t, remote.SetDeadline(time.Now().Add(2*time.Second)))
	proxy := outbound.NewBase(outbound.BaseOption{Name: "first", Type: C.Compatible})
	m := &C.Metadata{Type: C.TUN, NetWork: C.UDP, Host: "sample.test", DstPort: 443}
	events := make(chan smartUDPEvent, 5)
	c := observeSmartUDP(outbound.NewPacketConn(local, proxy), m, "test", "first", "", func(e smartUDPEvent) { events <- e }).(*observedSmartUDPConn)
	require.Equal(t, "association_opened", (<-events).Event)
	_, err = c.WriteTo(make([]byte, 1), remote.LocalAddr())
	require.NoError(t, err)
	first := <-events
	require.Equal(t, "first_write", first.Event)
	c.mu.Lock()
	c.firstWrite = time.Now().Add(-smartUDPReplyObservationDelay)
	c.mu.Unlock()
	_, err = c.WriteTo(make([]byte, 127), remote.LocalAddr())
	require.NoError(t, err)
	select {
	case event := <-events:
		require.Equal(t, "no_reply", event.Event)
		require.Equal(t, first.FlowID, event.FlowID)
	case <-time.After(time.Second):
		t.Fatal("missing no-reply observation")
	}
	packet := []byte("late reply")
	_, err = remote.WriteTo(packet, local.LocalAddr())
	require.NoError(t, err)
	got := make([]byte, 128)
	n, _, err := c.ReadFrom(got)
	require.NoError(t, err)
	require.Equal(t, packet, got[:n])
	require.Equal(t, "first_reply", (<-events).Event)
	require.NoError(t, c.Close())
	require.Equal(t, "association_closed", (<-events).Event)
}
