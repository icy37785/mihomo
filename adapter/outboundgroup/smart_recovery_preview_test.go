package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type smartPreviewFixture struct {
	smartRecoveryTestProxy
	historyURL string
	measure    func(context.Context) bool
	available  func() bool
	previews   atomic.Int32
	published  atomic.Int32
}

func (p *smartPreviewFixture) URLTest(ctx context.Context, url string, expected utils.IntRanges[uint16]) (uint16, error) {
	if p.available != nil && !p.available() {
		p.checks.Add(1)
		return 0, &outbound.HTTPConnectServerError{Status: "502 Bad Gateway"}
	}
	return p.smartRecoveryTestProxy.URLTest(ctx, url, expected)
}

func (p *smartPreviewFixture) HasSuccessfulTestForURL(url string) bool {
	return p.historyURL == url
}

func (p *smartPreviewFixture) PreviewURLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) func() bool {
	p.previews.Add(1)
	if !p.measure(ctx) {
		return nil
	}
	return func() bool {
		p.published.Add(1)
		return true
	}
}

func TestSmartPreviewSecondWaveDeliversWhileKnownDialStalls(t *testing.T) {
	for _, mode := range []string{"business-refused", "business-hangs", "known-delivered"} {
		t.Run(mode, func(t *testing.T) {
			const url = "http://health.example/"
			knownCanceled := make(chan struct{})
			makeExit := func(name string) *smartPreviewFixture {
				return &smartPreviewFixture{
					smartRecoveryTestProxy: smartRecoveryTestProxy{smartTCPTestProxy: smartTCPTestProxy{
						smartUDPTestProxy: smartUDPTestProxy{name: name},
						dial: func(context.Context, *C.Metadata) (C.Conn, error) {
							client, server := net.Pipe()
							go func() {
								defer server.Close()
								_, _ = io.WriteString(server, name)
							}()
							return outbound.NewConn(client, outbound.NewBase(outbound.BaseOption{Name: name, Type: C.Compatible})), nil
						},
					}},
					measure: func(context.Context) bool { return true },
				}
			}
			known, unknown := makeExit("known"), makeExit("unknown")
			known.historyURL = url
			switch mode {
			case "business-refused":
				known.dial = func(context.Context, *C.Metadata) (C.Conn, error) {
					return nil, errors.New("business dial refused")
				}
			case "business-hangs":
				known.dial = func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
					<-ctx.Done()
					close(knownCanceled)
					return nil, ctx.Err()
				}
			}
			s := smartUDPTestGroup(t, known, unknown)
			s.testUrl = url
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			preview := &smartRecoveryPreview{ctx: ctx, cancel: cancel, done: make(chan struct{})}
			episode := &smartRecoveryEpisode{}
			batch := &smartRecoveryBatch{episode: episode, members: s.GetProxies(false)}
			s.recoveryEpisode, s.recoveryPreview = episode, preview
			offers := make(chan smartRecoveryOffer)
			go func() {
				defer close(preview.done)
				s.runRecoveryPreview(preview, auditMetadata(), []C.Proxy{unknown, known}, nil, offers)
			}()
			select {
			case <-ctx.Done():
				t.Fatal("preview did not deliver a business connection")
			case offer := <-offers:
				defer offer.result.conn.Close()
				require.True(t, s.acceptRecoveryPreview(t.Context(), auditMetadata(), batch, offer))
				want := "unknown"
				if mode == "known-delivered" {
					want = "known"
				}
				require.NoError(t, offer.result.conn.SetReadDeadline(time.Now().Add(time.Second)))
				data, err := io.ReadAll(offer.result.conn)
				require.NoError(t, err)
				require.Equal(t, want, string(data))
			}
			select {
			case <-preview.done:
			case <-time.After(time.Second):
				t.Fatal("preview did not finish")
			}
			if mode == "known-delivered" {
				require.EqualValues(t, 1, known.published.Load())
				require.Zero(t, unknown.previews.Load())
			} else {
				require.Zero(t, known.published.Load())
				require.EqualValues(t, 1, unknown.published.Load())
			}
			if mode == "business-hangs" {
				select {
				case <-knownCanceled:
				default:
					t.Fatal("losing business dial was left running")
				}
			}
		})
	}
}

func TestSmartPreviewDoesNotAdvanceOrdinaryCursor(t *testing.T) {
	const url = "http://health.example/"
	stale := make([]C.Proxy, 100)
	for i := range stale {
		p := &smartPreviewFixture{}
		p.name = string(rune('A' + i))
		stale[i] = p
	}
	stale[5].(*smartPreviewFixture).historyURL = url
	s := smartUDPTestGroup(t, stale...)
	s.testUrl = url
	cursors := s.healthRecoveryCursor
	ordinary := selectRecoveryCohort(stale, &cursors)
	preview := s.previewRecoveryCohort(stale)
	require.Equal(t, ordinary, preview[:len(ordinary)])
	require.Contains(t, preview, stale[5])
	require.Zero(t, s.healthRecoveryCursor)
}

func TestSmartPreviewRejectionKeepsLateExitOrdinaryTurn(t *testing.T) {
	const url = "http://health.example/"
	primary := smartTCPTestProxy{
		smartUDPTestProxy: smartUDPTestProxy{name: "primary"},
		dial: func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	proxies := []C.Proxy{primary}
	var ready atomic.Bool
	rejected := make(chan struct{}, 1)
	var late *smartPreviewFixture
	for i := 1; i < 100; i++ {
		node := &smartPreviewFixture{
			available: func() bool { return false },
			measure:   func(context.Context) bool { return false },
		}
		node.name = fmt.Sprintf("exit-%03d", i)
		if i == 2 {
			late = node
			node.historyURL = url
			node.available = ready.Load
			node.measure = func(context.Context) bool {
				ok := ready.Load()
				rejected <- struct{}{}
				return ok
			}
			node.dial = func(context.Context, *C.Metadata) (C.Conn, error) {
				client, peer := net.Pipe()
				go func() {
					defer peer.Close()
					_, _ = io.WriteString(peer, "late exit")
				}()
				return outbound.NewConn(client, outbound.NewBase(outbound.BaseOption{Name: node.name, Type: C.Compatible})), nil
			}
		}
		proxies = append(proxies, node)
	}
	s := smartUDPTestGroup(t, proxies...)
	s.testUrl = url
	s.ctx, s.cancel = context.WithCancel(t.Context())
	t.Cleanup(func() { s.cancel(); s.waitForHealthRecovery() })
	dial := func(budget time.Duration) (C.Conn, error) {
		ctx, cancel := context.WithTimeout(t.Context(), budget)
		defer cancel()
		return s.DialContext(ctx, auditMetadata())
	}
	_, err := dial(40 * time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	s.waitForHealthRecovery()
	second := make(chan error, 1)
	go func() {
		conn, err := dial(500 * time.Millisecond)
		if conn != nil {
			_ = conn.Close()
		}
		second <- err
	}()
	select {
	case <-rejected:
	case <-time.After(time.Second):
		t.Fatal("late exit was never previewed")
	}
	ready.Store(true)
	require.ErrorIs(t, <-second, context.DeadlineExceeded)
	conn, err := dial(time.Second)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	data, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "late exit", string(data))
	require.EqualValues(t, 1, late.previews.Load())
	require.EqualValues(t, 1, late.checks.Load())
	require.Zero(t, late.published.Load())
}
