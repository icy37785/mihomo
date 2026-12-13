package smartexternal

import (
	"strings"

	"golang.org/x/exp/slices"
)

const RequestPolicyVersion = "request_purpose_v1"
const MaxRequestPolicyRules = 128

// 用途策略只影响本次请求的奖励，不修改证据本身。
type RequestPolicy struct {
	Version       string        `json:"version"`
	DefaultFactor float64       `json:"default_factor"`
	Rules         []RequestRule `json:"rules"`
}

type RequestRule struct {
	Host    string  `json:"host"`
	Match   string  `json:"match"`
	Group   string  `json:"group,omitempty"`
	Purpose string  `json:"purpose"`
	Factor  float64 `json:"factor"`
}

// 优先精确规则、最长域名、离 Smart 最近的指定组。
func (p *RequestPolicy) Match(host string, groups []string) (purpose string, factor float64) {
	if p == nil {
		return "", 1
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	var best *RequestRule
	bestGroup := len(groups)
	for i := range p.Rules {
		rule := &p.Rules[i]
		if host != rule.Host && (rule.Match != "suffix" || !strings.HasSuffix(host, "."+rule.Host)) {
			continue
		}
		group := len(groups)
		if rule.Group != "" {
			group = slices.Index(groups, rule.Group)
			if group < 0 {
				continue
			}
		}
		if best == nil || requestRulePrecedes(rule, group, best, bestGroup) {
			best, bestGroup = rule, group
		}
	}
	if best != nil {
		return best.Purpose, best.Factor
	}
	return "general", p.DefaultFactor
}

func requestRulePrecedes(rule *RequestRule, group int, best *RequestRule, bestGroup int) bool {
	if rule.Match != best.Match {
		return rule.Match == "exact"
	}
	if len(rule.Host) != len(best.Host) {
		return len(rule.Host) > len(best.Host)
	}
	return group < bestGroup
}
