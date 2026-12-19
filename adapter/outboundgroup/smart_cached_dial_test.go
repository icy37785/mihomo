package outboundgroup

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestSmartCachedDialRecovery(t *testing.T) {
	for _, mode := range []string{"stall", "error", "healthy", "manual", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			var backups atomic.Int32
			ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
			defer cancel()
			a := tcpContractExit("a", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				switch mode {
				case "healthy":
					return tcpContractConn("a"), nil
				case "error":
					return nil, errors.New("transport failure")
				case "cancel":
					cancel()
				}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			b := tcpContractExit("b", func(context.Context, *C.Metadata) (C.Conn, error) { backups.Add(1); return tcpContractConn("b"), nil })
			s := newTCPContractGroup(t, a, b)
			m := auditMetadata()
			m.Type = C.REDIR
			s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
			if mode == "manual" {
				s.ForceSet("a")
			}
			conn, err := s.DialContext(ctx, m)
			if mode == "manual" || mode == "cancel" {
				require.Error(t, err)
				require.Zero(t, backups.Load())
				return
			}
			require.NoError(t, err)
			winner := "b"
			if mode == "healthy" {
				winner = "a"
				require.Zero(t, backups.Load())
			} else {
				require.EqualValues(t, 1, backups.Load())
			}
			requireTCPContractPayload(t, conn, winner)
			w, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
			require.Equal(t, []string{winner}, w)
		})
	}
}

type cachedHopProxy struct {
	C.Proxy
	hop string
}

func (p cachedHopProxy) SmartDialerProxy() string { return p.hop }

func TestSmartDialHistoryIndependentOfProbe(t *testing.T) {
	a := cachedHopProxy{contractEchoProxy(t, "a"), "via"}
	b := cachedHopProxy{contractEchoProxy(t, "b"), "via"}
	c := cachedHopProxy{contractEchoProxy(t, "c"), "via"}
	direct := contractEchoProxy(t, "direct")
	pool := []C.Proxy{a, b, c, direct}
	s := newTCPContractGroup(t, pool...)
	now := time.Now()
	record := func(p C.Proxy, i int, success bool) {
		s.dialHealth.record(pool, p, now.Add(time.Duration(i)*time.Millisecond), success)
	}
	first := func() string { return s.orderBusinessTCP(t.Context(), pool, pool)[0].Name() }
	record(a, -6, false)
	require.Equal(t, "a", first())
	record(a, -5, false)
	require.True(t, a.AliveForTestUrl(""))
	require.Equal(t, "b", first(), "one failing exit cannot implicate siblings")
	record(b, -4, false)
	require.Equal(t, "direct", first())
	require.False(t, s.dialHealth.delayed(pool, c, now.Add(61*time.Second)))
	require.False(t, s.dialHealth.delayed(append([]C.Proxy(nil), pool...), a, now))
	record(b, -3, true)
	require.Equal(t, "b", first())
	record(a, -2, true)
	record(a, -7, false)
	require.Equal(t, "a", first())
}

func TestSmartCachedAlternateKeepsOnlyAvailablePath(t *testing.T) {
	a := tcpContractExit("slow", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		select {
		case <-time.After(160 * time.Millisecond):
			return tcpContractConn("slow"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	dead := &fallbackProbe{Proxy: contractEchoProxy(t, "dead"), dead: true}
	s := newTCPContractGroup(t, a, dead)
	m := auditMetadata()
	m.Type = C.REDIR
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
	ctx, cancel := context.WithTimeout(t.Context(), 280*time.Millisecond)
	defer cancel()
	conn, err := s.DialContext(ctx, m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "slow")
	require.Zero(t, dead.calls.Load())
}

func TestSmartActualDialFailuresDemoteAcrossTargets(t *testing.T) {
	var attempts atomic.Int32
	bad := tcpContractExit("bad", func(context.Context, *C.Metadata) (C.Conn, error) {
		attempts.Add(1)
		return nil, context.DeadlineExceeded
	})
	good := contractEchoProxy(t, "good")
	s := newTCPContractGroup(t, bad, good)
	for _, target := range []string{"one.example", "two.example", "three.example"} {
		m := auditMetadata()
		m.Type = C.REDIR
		m.Host, m.SmartTarget = target, target
		s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{bad})
		conn, err := s.DialContext(t.Context(), m)
		require.NoError(t, err)
		requireTCPContractPayload(t, conn, "good")
	}
	require.EqualValues(t, 2, attempts.Load())
}
