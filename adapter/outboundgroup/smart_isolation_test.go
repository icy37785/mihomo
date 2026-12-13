package outboundgroup

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

type smartTCPTestProxy struct {
	smartUDPTestProxy
	dial func(context.Context, *C.Metadata) (C.Conn, error)
}

func (p smartTCPTestProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	return p.dial(ctx, metadata)
}

func TestSmartConcurrentAddressFamiliesDialIndependently(t *testing.T) {
	first := make(chan struct{})
	release := make(chan struct{})
	ipv4Err := errors.New("IPv4 route unavailable")
	adapter := outbound.NewBase(outbound.BaseOption{Name: "test-node", Type: C.Compatible})
	proxy := smartTCPTestProxy{smartUDPTestProxy: smartUDPTestProxy{name: adapter.Name()}, dial: func(_ context.Context, metadata *C.Metadata) (C.Conn, error) {
		if metadata.DstIP.Is4() {
			select {
			case <-first:
			default:
				close(first)
			}
			<-release
			return nil, ipv4Err
		}
		conn, peer := net.Pipe()
		t.Cleanup(func() { _ = peer.Close() })
		return outbound.NewConn(conn, adapter), nil
	}}
	group := smartUDPTestGroup(t, proxy)
	ipv4 := &C.Metadata{NetWork: C.TCP, SmartTarget: "shared-target", DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 443}
	ipv6 := ipv4.Clone()
	ipv6.DstIP = netip.MustParseAddr("2001:db8::1")

	result := make(chan error, 1)
	go func() {
		_, err := group.DialContext(t.Context(), ipv4)
		result <- err
	}()
	defer func() {
		close(release)
		require.ErrorIs(t, <-result, ipv4Err)
	}()
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("IPv4 dial did not start")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	conn, err := group.DialContext(ctx, ipv6)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

func TestSmartUDPWinnerDoesNotCloseTCPTracker(t *testing.T) {
	first := outbound.NewBase(outbound.BaseOption{Name: "tcp-exit", Type: C.Compatible})
	second := smartUDPTestProxy{name: "udp-exit", udp: true}
	group := newTCPContractGroup(t, second)

	conn, peer := net.Pipe()
	defer peer.Close()
	tcp := outbound.NewConn(conn, first)
	tcp.AppendToChains(group)
	metadata := &C.Metadata{NetWork: C.TCP, SmartTarget: t.Name(), DstPort: 443}
	tracker := statistic.NewTCPTracker(tcp, statistic.DefaultManager, metadata, nil, 0, 0, true)
	defer tracker.Close()

	udp := metadata.Clone()
	udp.UUID = ""
	udp.NetWork = C.UDP
	require.NotEmpty(t, group.adoptWinner(t.Context(), udp, second, nil, group.GetProxies(false), smartPrioritySelection{}, false))
	require.NotNil(t, statistic.DefaultManager.Get(metadata.UUID))
}
