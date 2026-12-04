package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/stretchr/testify/require"
)

type smartHealthTestProvider struct {
	P.ProxyProvider
	fullChecks atomic.Int32
}

func (*smartHealthTestProvider) Touch()          {}
func (*smartHealthTestProvider) Version() uint32 { return 0 }
func (p *smartHealthTestProvider) HealthCheck()  { p.fullChecks.Add(1) }

func TestSmartConnectHealthChecks(t *testing.T) {
	for _, tc := range []struct {
		name         string
		healthStatus int
		mixed        bool
		wantChecks   int32
		wantProbes   int32
	}{
		{name: "target_5xx_only", healthStatus: 204, wantProbes: 1},
		{name: "unhealthy_exit", healthStatus: 502, wantChecks: 1, wantProbes: 1},
		{name: "mixed_earlier_failure", healthStatus: 204, mixed: true, wantChecks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != http.MethodConnect || req.Host != "health.example:80" {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				probes.Add(1)
				conn, rw, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				if tc.healthStatus != http.StatusNoContent {
					fmt.Fprint(rw, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
					_ = rw.Flush()
					return
				}
				fmt.Fprint(rw, "HTTP/1.1 200 Connection Established\r\n\r\n")
				if rw.Flush() != nil {
					return
				}
				head, err := http.ReadRequest(rw.Reader)
				if err != nil {
					return
				}
				_ = head.Body.Close()
				fmt.Fprint(rw, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
				_ = rw.Flush()
			}))
			defer srv.Close()
			host, portString, err := net.SplitHostPort(srv.Listener.Addr().String())
			require.NoError(t, err)
			port, err := strconv.Atoi(portString)
			require.NoError(t, err)
			httpProxy, err := outbound.NewHttp(outbound.HttpOption{Name: "http-exit", Server: host, Port: port})
			require.NoError(t, err)
			proxies := []C.Proxy{adapter.NewProxy(httpProxy)}
			if tc.mixed {
				proxies = append([]C.Proxy{smartTCPTestProxy{
					smartUDPTestProxy: smartUDPTestProxy{name: "earlier"},
					dial: func(context.Context, *C.Metadata) (C.Conn, error) {
						return nil, errors.New("transport unavailable")
					},
				}}, proxies...)
			}
			s := smartUDPTestGroup(t, proxies...)
			provider := &smartHealthTestProvider{}
			s.providers = []P.ProxyProvider{provider}
			s.providerVersions = []uint32{0}
			s.testUrl, s.expectedStatus = "http://health.example/", "204"
			s.testUrlHost = auditMetadata().Host // Isolate the health check from node statistics.
			s.failedTimes, s.failedTime, s.maxFailedTimes = 1, time.Now(), 2
			_, err = s.DialContext(t.Context(), auditMetadata())
			require.Error(t, err)
			require.Eventually(t, func() bool {
				s.failedTestMux.Lock()
				defer s.failedTestMux.Unlock()
				return s.failedTimes == 0 && !s.failedTesting.Load()
			}, time.Second, time.Millisecond)
			require.Equal(t, tc.wantChecks, provider.fullChecks.Load())
			require.Equal(t, tc.wantProbes, probes.Load())
		})
	}
}

type smartRecoveryTestProxy struct {
	smartTCPTestProxy
	alive  atomic.Bool
	checks atomic.Int32
}

func (p *smartRecoveryTestProxy) AliveForTestUrl(string) bool { return p.alive.Load() }
func (p *smartRecoveryTestProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	p.checks.Add(1)
	p.alive.Store(true)
	return 1, nil
}

func TestSmartRechecksStaleBackupAfterOnlyExitTimesOut(t *testing.T) {
	for _, mode := range []string{"automatic", "manual", "no_recheck"} {
		t.Run(mode, func(t *testing.T) {
			stalled := smartTCPTestProxy{
				smartUDPTestProxy: smartUDPTestProxy{name: "stalled"},
				dial: func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			backup := &smartRecoveryTestProxy{smartTCPTestProxy: smartTCPTestProxy{
				smartUDPTestProxy: smartUDPTestProxy{name: "backup"},
				dial: func(context.Context, *C.Metadata) (C.Conn, error) {
					conn, peer := net.Pipe()
					go func() {
						defer peer.Close()
						_, _ = peer.Write([]byte("ready"))
					}()
					base := outbound.NewBase(outbound.BaseOption{Name: "backup", Type: C.Compatible})
					return outbound.NewConn(conn, base), nil
				},
			}}
			s := smartUDPTestGroup(t, stalled, backup)
			s.testUrl, s.expectedStatus = "http://health.example/", "204"
			if mode == "manual" {
				require.NoError(t, s.Set(stalled.Name()))
			}
			if mode == "no_recheck" {
				s.healthRecovery.Store(true)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
			defer cancel()
			_, err := s.DialContext(ctx, auditMetadata())
			require.ErrorIs(t, err, context.DeadlineExceeded)
			if mode == "manual" {
				require.False(t, s.healthRecovery.Load())
				require.Zero(t, backup.checks.Load())
				return
			}
			if mode == "no_recheck" {
				again, stop := context.WithTimeout(t.Context(), 25*time.Millisecond)
				defer stop()
				_, err := s.DialContext(again, auditMetadata())
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Zero(t, backup.checks.Load())
				return
			}
			require.Eventually(t, func() bool { return !s.healthRecovery.Load() }, time.Second, time.Millisecond)
			require.True(t, backup.alive.Load())
			require.EqualValues(t, 1, backup.checks.Load())
			next, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			conn, err := s.DialContext(next, auditMetadata())
			require.NoError(t, err)
			defer conn.Close()
			payload := make([]byte, 5)
			n, err := conn.Read(payload)
			require.NoError(t, err)
			require.Equal(t, "ready", string(payload[:n]))
		})
	}
}
