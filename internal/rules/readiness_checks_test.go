package rules

import (
	"testing"
)

func checkOf(t *testing.T, checks []Check, key string) Check {
	t.Helper()
	for _, check := range checks {
		if check.Key == key {
			return check
		}
	}
	t.Fatalf("checks have no %q item: %+v", key, checks)
	return Check{}
}

// TestReadinessChecks__NameEveryBlockedAndUnknownState drives the item builder
// with the fact combinations the resolver can produce, without re-reading any
// source.
func TestReadinessChecks__NameEveryBlockedAndUnknownState(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())

	sourceReady := service.readinessChecks(Resolution{sourceKnown: true, SourceGeneration: 3})
	if check := checkOf(t, sourceReady, "source"); check.Status != OutcomeReady || check.Detail != "目录代际 3 可读" {
		t.Fatalf("source check = %+v, want the generation detail", check)
	}

	agentUnknown := service.readinessChecks(Resolution{
		sourceKnown: true,
		Findings:    []Finding{{Code: "agent_unknown", Message: "agent is gone"}},
	})
	if check := checkOf(t, agentUnknown, "agent"); check.Status != OutcomeUnknown || check.Detail != "agent is gone" {
		t.Fatalf("agent check = %+v, want the unknown finding", check)
	}

	unbound := service.readinessChecks(Resolution{
		sourceKnown: true, agentKnown: true, bindingKnown: true,
		Findings: []Finding{{Code: "runtime_unbound", Message: "no Foreman runtime"}},
	})
	if check := checkOf(t, unbound, "agent"); check.Status != OutcomeConfigBlocked {
		t.Fatalf("agent check = %+v, want config_blocked", check)
	}
	if check := checkOf(t, unbound, "runtime"); check.Status != OutcomeConfigBlocked {
		t.Fatalf("runtime check = %+v, want config_blocked", check)
	}

	unread := service.readinessChecks(Resolution{sourceKnown: true, agentKnown: true})
	if check := checkOf(t, unread, "runtime"); check.Status != OutcomeUnknown || check.Detail != "实际 runtime 未确定" {
		t.Fatalf("runtime check = %+v, want unknown", check)
	}

	rulesUndecided := service.readinessChecks(Resolution{sourceKnown: true, agentKnown: true, bindingKnown: true, rulesKnown: true})
	if check := checkOf(t, rulesUndecided, "rules"); check.Status != OutcomeUnknown || check.Detail != "规则选择未完成" {
		t.Fatalf("rules check = %+v, want unknown", check)
	}

	projectUnknown := service.readinessChecks(Resolution{
		sourceKnown: true, agentKnown: true, bindingKnown: true, rulesKnown: true,
		Findings: []Finding{
			{Code: "no_matching_rule", Message: "no rule matched"},
			{Code: "project_unknown", Message: "project is unknown"},
		},
	})
	if check := checkOf(t, projectUnknown, "rules"); check.Status != OutcomeUnknown || check.Detail != "项目身份未知，规则命中未判定" {
		t.Fatalf("rules check = %+v, want the unknown project detail", check)
	}
	noMatch := service.readinessChecks(Resolution{
		sourceKnown: true, agentKnown: true, bindingKnown: true, rulesKnown: true,
		Findings: []Finding{{Code: "no_matching_rule", Message: "no rule matched"}},
	})
	if check := checkOf(t, noMatch, "rules"); check.Status != OutcomeConfigBlocked || check.Detail != "no rule matched" {
		t.Fatalf("rules check = %+v, want the no-match detail", check)
	}

	for _, code := range []string{"rule_conflict", "continuation_environment_mismatch"} {
		checks := service.readinessChecks(Resolution{
			sourceKnown: true, agentKnown: true, bindingKnown: true, rulesKnown: true,
			Findings: []Finding{{Code: code, Message: code + " detail"}},
		})
		if check := checkOf(t, checks, "rules"); check.Status != OutcomeConfigBlocked || check.Detail != code+" detail" {
			t.Fatalf("%s rules check = %+v, want config_blocked", code, check)
		}
	}

	registryUnreadable := service.readinessChecks(Resolution{
		Findings: []Finding{{Code: "environment_registry_unreadable", Message: "registry down"}},
	})
	if check := checkOf(t, registryUnreadable, "environment"); check.Status != OutcomeUnknown || check.Detail != "registry down" {
		t.Fatalf("environment check = %+v, want unknown", check)
	}

	noEnvironment := service.readinessChecks(Resolution{sourceKnown: true, agentKnown: true, bindingKnown: true})
	if check := checkOf(t, noEnvironment, "environment"); check.Status != OutcomeUnknown || check.Detail != "环境注册表未读取" {
		t.Fatalf("environment check = %+v, want unknown", check)
	}
	if check := checkOf(t, noEnvironment, "capacity"); check.Status != OutcomeUnknown || check.Detail != "环境未确定，无法读取容量" {
		t.Fatalf("capacity check = %+v, want unknown", check)
	}

	cliUnread := service.readinessChecks(Resolution{cliKnown: true})
	if check := checkOf(t, cliUnread, "cli_multica"); check.Status != OutcomeUnknown || check.Detail != "Multica CLI 发布事实未读取" {
		t.Fatalf("multica CLI check = %+v, want unknown", check)
	}
	if check := checkOf(t, cliUnread, "cli_agent"); check.Status != OutcomeUnknown || check.Detail != "provider 未确定" {
		t.Fatalf("agent CLI check = %+v, want unknown provider", check)
	}

	configNotRequired := service.readinessChecks(Resolution{Config: ConfigFacts{Known: true, Readability: "not_required"}})
	if check := checkOf(t, configNotRequired, "config"); check.Status != OutcomeReady || check.Detail != "所选配置无需 Secret" {
		t.Fatalf("config check = %+v, want ready", check)
	}
	configUnverified := service.readinessChecks(Resolution{Config: ConfigFacts{Known: true, Readability: "unverified"}})
	if check := checkOf(t, configUnverified, "config"); check.Status != OutcomeUnknown || check.Detail != "配置 Secret 缺少投影身份可读性验证事实" {
		t.Fatalf("config check = %+v, want unknown", check)
	}
	configUnread := service.readinessChecks(Resolution{})
	if check := checkOf(t, configUnread, "config"); check.Status != OutcomeUnknown || check.Detail != "配置事实未读取" {
		t.Fatalf("config check = %+v, want unknown", check)
	}
}

// TestReadinessOutcome__TakesTheMostSevereItem pins the report's single outcome.
func TestReadinessOutcome__TakesTheMostSevereItem(t *testing.T) {
	cases := []struct {
		checks []Check
		want   Outcome
	}{
		{[]Check{{Status: OutcomeReady}, {Status: OutcomeUnknown}}, OutcomeUnknown},
		{[]Check{{Status: OutcomeTemporarilySaturated}, {Status: OutcomeConfigBlocked}}, OutcomeConfigBlocked},
		{[]Check{{Status: OutcomeConfigBlocked}, {Status: OutcomeUnmanaged}}, OutcomeUnmanaged},
		{[]Check{{Status: OutcomeUnknown}, {Status: OutcomeReady}}, OutcomeUnknown},
		{nil, OutcomeReady},
	}
	for _, tc := range cases {
		if got := readinessOutcome(tc.checks); got != tc.want {
			t.Fatalf("outcome of %+v = %q, want %q", tc.checks, got, tc.want)
		}
	}
}

// TestPrimaryFindingPicksTheOutcomeCode keeps the headline finding tied to the
// outcome, with the first finding as the fallback.
func TestPrimaryFinding__PicksTheOutcomeCode(t *testing.T) {
	res := Resolution{Findings: []Finding{
		{Code: "source_unknown", Message: "source"},
		{Code: "environment_unavailable", Message: "environment"},
	}}
	if got := primaryFinding(res, OutcomeConfigBlocked); got == nil || got.Code != "environment_unavailable" {
		t.Fatalf("blocked primary = %+v", got)
	}
	if got := primaryFinding(res, OutcomeUnknown); got == nil || got.Code != "source_unknown" {
		t.Fatalf("unknown primary = %+v", got)
	}
	if got := primaryFinding(res, OutcomeTemporarilySaturated); got == nil || got.Code != "source_unknown" {
		t.Fatalf("fallback primary = %+v, want the first finding", got)
	}
	if got := primaryFinding(Resolution{}, OutcomeUnknown); got != nil {
		t.Fatalf("empty primary = %+v, want nil", got)
	}
	if got := primaryFinding(res, OutcomeReady); got != nil {
		t.Fatalf("ready primary = %+v, want nil", got)
	}
	if got := firstFindingMessage(Resolution{}, "missing"); got != "未判定" {
		t.Fatalf("default finding message = %q", got)
	}
}
