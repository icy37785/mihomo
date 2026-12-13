package outboundgroup

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

type countedPacketConn struct {
	smartUDPTestConn
	closed atomic.Int32
}

func (c *countedPacketConn) Close() error { c.closed.Add(1); return nil }

func TestSmartUDPRejectsUnusableAssociation(t *testing.T) {
	for _, failure := range []string{"late", "error", "canceled"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			rejected := &countedPacketConn{}
			first := smartUDPTestProxy{name: "A", udp: true, listen: func(attempt context.Context) (C.PacketConn, error) {
				switch failure {
				case "late":
					<-attempt.Done()
				case "error":
					return rejected, errors.New("transport")
				case "canceled":
					cancel()
				}
				return rejected, nil
			}}
			second := smartUDPTestProxy{name: "B", udp: true, listen: func(context.Context) (C.PacketConn, error) { return smartUDPTestConn{}, nil }}
			s := newTCPContractGroup(t, first, second)
			m := auditMetadata()
			m.NetWork = C.UDP
			pc, err := s.ListenPacketContext(ctx, m)
			if pc != nil {
				defer pc.Close()
			}
			require.Equal(t, int32(1), rejected.closed.Load())
			current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
			if failure == "canceled" {
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, pc)
				require.Empty(t, current)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"B"}, current)
		})
	}
}

func TestSmartUDPStaleDialDoesNotChangeWinner(t *testing.T) {
	for _, failed := range []bool{false, true} {
		name := "success"
		if failed {
			name = "failure"
		}
		t.Run(name, func(t *testing.T) {
			started, release := make(chan struct{}, 1), make(chan struct{})
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			old := smartUDPTestProxy{name: "A", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if failed {
					return nil, errors.New("transport")
				}
				return smartUDPTestConn{}, nil
			}}
			other := smartUDPTestProxy{name: "B", udp: true}
			s := newTCPContractGroup(t, old, other)
			m := auditMetadata()
			m.NetWork = C.UDP
			key := s.unwrapKey(m)
			s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{old})
			done := make(chan error, 1)
			go func() {
				pc, err := s.ListenPacketContext(ctx, m.Clone())
				if pc != nil {
					_ = pc.Close()
				}
				done <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			s.store.DeleteUnwrapResult(s.Name(), s.configName, key)
			s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{other})
			close(release)
			require.Equal(t, failed, <-done != nil)
			current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
			require.Equal(t, []string{"B"}, current)
		})
	}
}

func TestSmartMediaKeepsOrdinaryWinnerAndStream(t *testing.T) {
	first := tcpContractExit("A", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("A"), nil })
	second := tcpContractExit("B", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("B"), nil })
	s := newTCPContractGroup(t, first, second)
	m := auditMetadata()
	m.Type = C.TUN
	m.SmartTarget = t.Name()
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{second})
	client, peer := net.Pipe()
	defer peer.Close()
	conn := outbound.NewConn(client, outbound.NewBase(outbound.BaseOption{Name: "B", Type: C.Compatible}))
	conn.AppendToChains(s)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, true)
	defer tracker.Close()
	for _, domain := range []string{"cache.GOOGLEVIDEO.com.", "cdn.hls.ttvnw.net"} {
		video := m.Clone()
		video.UUID = ""
		video.Host = ""
		video.ObservationHost = domain
		c, err := s.DialContext(t.Context(), video)
		require.NoError(t, err)
		requireTCPContractPayload(t, c, "A")
		require.NotNil(t, statistic.DefaultManager.Get(tracker.ID()))
		require.Equal(t, "B", s.Unwrap(m.Clone(), false).Name())
	}
}
