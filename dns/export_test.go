package dns

import (
	C "github.com/metacubex/mihomo/constant"
)

func NewSmartDoHClientForTest(url string, proxy C.ProxyAdapter) *dnsOverHTTPS {
	return newDoHClient(url, nil, false, map[string]string{"skip-cert-verify": "true"}, proxy, "").(*dnsOverHTTPS)
}
