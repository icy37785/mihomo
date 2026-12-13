package smartexternal

import (
	"errors"
	"net/netip"
	"strings"
)

// 限制选路锁内的匹配工作量，非法策略必须拒绝整份快照。
func (p *RequestPolicy) validate(mode string) error {
	if p == nil {
		return nil
	}
	validFactor := func(v float64) bool { return v > 0 && v <= 1 }
	if mode != "apply" || p.Version != RequestPolicyVersion || !validFactor(p.DefaultFactor) || len(p.Rules) == 0 || len(p.Rules) > MaxRequestPolicyRules {
		return errors.New("unsupported external reward request policy")
	}
	seen := make(map[[3]string]bool, len(p.Rules))
	for _, r := range p.Rules {
		switch r.Purpose {
		case "general", "download", "media", "communication", "latency":
		default:
			return errors.New("unknown external reward request purpose")
		}
		key := [3]string{r.Host, r.Match, r.Group}
		if seen[key] || (r.Match != "exact" && r.Match != "suffix") || !validRewardDomain(r.Host) || !validFactor(r.Factor) ||
			len(r.Group) > 256 || strings.TrimSpace(r.Group) != r.Group || strings.ContainsAny(r.Group, "\x00\r\n") {
			return errors.New("invalid or duplicate external reward request rule")
		}
		seen[key] = true
	}
	return nil
}

func validRewardDomain(host string) bool {
	if len(host) > 253 || !strings.Contains(host, ".") {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}
