package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type smartUDPTestProxy struct {
	C.Proxy
	name   string
	udp    bool
	listen func(context.Context) (C.PacketConn, error)
}

func (p smartUDPTestProxy) Name() string                      { return p.name }
func (p smartUDPTestProxy) SupportUDP() bool                  { return p.udp }
func (p smartUDPTestProxy) Type() C.AdapterType               { return C.Compatible }
func (p smartUDPTestProxy) AliveForTestUrl(string) bool       { return true }
func (p smartUDPTestProxy) LastDelayForTestUrl(string) uint16 { return 10 }
func (p smartUDPTestProxy) ListenPacketContext(ctx context.Context, _ *C.Metadata) (C.PacketConn, error) {
	return p.listen(ctx)
}

type smartUDPTestConn struct{ C.PacketConn }

func (smartUDPTestConn) AppendToChains(C.ProxyAdapter) {}
func (smartUDPTestConn) Close() error                  { return nil }

func smartUDPTestGroup(t testing.TB, proxies ...C.Proxy) *Smart {
	t.Helper()
	smart.InitCache()
	store := &smart.Store{}
	group := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{Name: t.Name(), Type: C.Smart}),
		store:     store,
		ctx:       context.Background(),
		exitWatch: smart.NewExitWatcher(smart.ExitWatcherOptions{Name: t.Name(), Store: store}),
	}
	group.providerProxies = proxies
	return group
}

func TestSmartUDPLeavesTimeForNextCandidate(t *testing.T) {
	first := smartUDPTestProxy{name: "stalled", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	second := smartUDPTestProxy{name: "working", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return smartUDPTestConn{}, nil
	}}
	s := smartUDPTestGroup(t, first, second)
	metadata := &C.Metadata{NetWork: C.UDP, Host: "example.org", DstPort: 443}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	conn, err := s.ListenPacketContext(ctx, metadata)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata))
	require.Equal(t, []string{second.Name()}, winner)
	tcp := metadata.Clone()
	tcp.NetWork = C.TCP
	winner, _ = s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(tcp))
	require.Empty(t, winner)
}

func TestSmartRejectsTCPOnlyUDPCandidates(t *testing.T) {
	p := smartUDPTestProxy{name: "tcp-only", listen: func(context.Context) (C.PacketConn, error) {
		t.Error("attempted UDP on a TCP-only proxy")
		return nil, C.ErrNotSupport
	}}
	for _, name := range []string{"fallback", "manual selection"} {
		t.Run(name, func(t *testing.T) {
			s := smartUDPTestGroup(t, p)
			if name == "manual selection" {
				require.NoError(t, s.Set(p.Name()))
			}
			metadata := &C.Metadata{NetWork: C.UDP, Host: "example.org", DstPort: 443}
			conn, err := s.ListenPacketContext(t.Context(), metadata)
			require.ErrorIs(t, err, C.ErrNotSupport)
			require.Nil(t, conn)
			require.Equal(t, p.Name(), s.Unwrap(metadata, false).Name())
		})
	}
}
