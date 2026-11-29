package dns_test

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type doHTestProxy struct {
	*outbound.Base
	dial  func(context.Context) (net.Conn, error)
	count atomic.Int32
}

type doHProxyHealth struct {
	C.Proxy
	delay uint16
}

func (p *doHProxyHealth) AliveForTestUrl(string) bool       { return true }
func (p *doHProxyHealth) LastDelayForTestUrl(string) uint16 { return p.delay }

func TestSmartDoHBackupRecoversStalledQuery(t *testing.T) {
	for _, stage := range []string{"TLS", "DoH", "healthy", "manual"} {
		t.Run(stage, func(t *testing.T) {
			okServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := base64.RawURLEncoding.DecodeString(r.URL.Query().Get("dns"))
				query := new(D.Msg)
				if err != nil || query.Unpack(data) != nil {
					http.Error(w, "invalid DNS query", http.StatusBadRequest)
					return
				}
				reply := new(D.Msg).SetReply(query)
				wire, _ := reply.Pack()
				w.Header().Set("Content-Type", "application/dns-message")
				_, _ = w.Write(wire)
			}))
			defer okServer.Close()

			primaryAddr := okServer.Listener.Addr().String()
			switch stage {
			case "TLS":
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
				defer ln.Close()
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					conn, err := ln.Accept()
					if err == nil {
						defer conn.Close()
						<-stop
					}
				}()
				primaryAddr = ln.Addr().String()
			case "DoH", "manual":
				stalled := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
					<-req.Context().Done()
				}))
				defer stalled.Close()
				primaryAddr = stalled.Listener.Addr().String()
			}

			first := newDoHTestProxy("first", primaryAddr)
			second := newDoHTestProxy("second", okServer.Listener.Addr().String())
			proxies := []C.Proxy{&doHProxyHealth{Proxy: adapter.NewProxy(first), delay: 1}, &doHProxyHealth{Proxy: adapter.NewProxy(second), delay: 2}}
			health := provider.NewHealthCheck(proxies, "", 0, 0, false, nil)
			pd, err := provider.NewCompatibleProvider(t.Name(), proxies, health)
			require.NoError(t, err)
			defer pd.Close()
			// Smart persists winners by group name across test processes.
			groupName := filepath.Base(filepath.Dir(t.TempDir()))
			group, err := outboundgroup.NewSmart(outboundgroup.GroupCommonOption{Name: groupName}, outboundgroup.SmartOption{}, proxies[0], []P.ProxyProvider{pd})
			require.NoError(t, err)
			defer group.Close()
			if stage == "manual" {
				require.NoError(t, group.Set(first.Name()))
			}

			doh := dns.NewSmartDoHClientForTest(okServer.URL+"/dns-query", group)
			defer doh.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
			defer cancel()
			query := new(D.Msg).SetQuestion("example.org.", D.TypeA)
			reply, err := doh.ExchangeContext(ctx, query)
			if stage == "manual" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Zero(t, second.count.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, query.Id, reply.Id)
			require.Equal(t, query.Question, reply.Question)
			require.EqualValues(t, 1, first.count.Load())
			if stage == "healthy" {
				require.Zero(t, second.count.Load())
				return
			}

			require.EqualValues(t, 1, second.count.Load())
			reply, err = doh.ExchangeContext(t.Context(), query)
			require.NoError(t, err)
			require.Equal(t, query.Question, reply.Question)
			require.EqualValues(t, 1, first.count.Load())
			require.EqualValues(t, 1, second.count.Load())
		})
	}
}

func newDoHTestProxy(name, addr string) *doHTestProxy {
	base := outbound.NewBase(outbound.BaseOption{Name: name, Type: C.Socks5})
	return &doHTestProxy{Base: base, dial: func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}}
}

func (p *doHTestProxy) DialContext(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
	p.count.Add(1)
	conn, err := p.dial(ctx)
	if err != nil {
		return nil, err
	}
	return outbound.NewConn(conn, p), nil
}
