package entity

import (
	"errors"
	"testing"
)

func TestSelectBestChannelBindingPrefersExactGroupOverWildcard(t *testing.T) {
	t.Parallel()

	wildcardAny := ChannelBinding{BindingID: "b-any", ChatScope: ChannelChatScopeAny, ExternalChatID: "*"}
	wildcardGroup := ChannelBinding{BindingID: "b-group-wild", ChatScope: ChannelChatScopeGroup, ExternalChatID: "*"}
	exactGroup := ChannelBinding{BindingID: "b-group-exact", ChatScope: ChannelChatScopeGroup, ExternalChatID: "oc_123"}

	best, ok := SelectBestChannelBinding([]ChannelBinding{wildcardAny, wildcardGroup, exactGroup})
	if !ok || best.BindingID != "b-group-exact" {
		t.Fatalf("SelectBestChannelBinding = (%+v, %v), want b-group-exact", best, ok)
	}
}

func TestChannelBindingTriggerAndAllowlistRules(t *testing.T) {
	t.Parallel()

	b := ChannelBinding{
		BindingID:      "b-1",
		AccountID:      "acct-1",
		ProjectID:      "soc",
		InstanceID:     "feishu-bot-1",
		ChatScope:      ChannelChatScopeGroup,
		ExternalChatID: "oc_secops",
		ChannelTriggerPolicy: ChannelTriggerPolicy{
			TriggerMode:    ChannelTriggerPrefix,
			TriggerPrefix:  "/soc",
			AllowedUserIDs: []string{"ou_alice"},
		},
		ChannelRouteTarget: ChannelRouteTarget{
			TargetBackendKind: "http",
			TargetBackendName: "python-soc",
		},
		Enabled: true,
	}

	if err := b.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	if _, ok := b.MatchesTrigger("hello team", false); ok {
		t.Fatal("message without prefix must not trigger")
	}

	cleaned, ok := b.MatchesTrigger("/soc check host web-01", false)
	if !ok || cleaned != "check host web-01" {
		t.Fatalf("MatchesTrigger = (%q, %v), want ('check host web-01', true)", cleaned, ok)
	}

	if !b.AllowsUser("ou_alice") || b.AllowsUser("ou_stranger") {
		t.Fatal("unexpected AllowsUser evaluation")
	}

	bad := ChannelBinding{BindingID: "b-2", AccountID: "a", ProjectID: "p", InstanceID: "i", ChatScope: "invalid"}
	if err := bad.Validate(); !errors.Is(err, ErrInvalidChannel) {
		t.Fatalf("invalid binding error = %v, want ErrInvalidChannel", err)
	}
}
