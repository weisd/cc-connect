package config

import "testing"

func boolPtr(v bool) *bool { return &v }

func TestEffectiveInstantReply_ProjectOverride(t *testing.T) {
	cfg := &Config{
		InstantReply: InstantReplyConfig{Enabled: boolPtr(false), Content: "global"},
	}
	proj := &ProjectConfig{
		InstantReply: &InstantReplyConfig{Enabled: boolPtr(true), Content: "收到"},
	}
	got := EffectiveInstantReply(cfg, proj)
	if got.Enabled == nil || !*got.Enabled || got.Content != "收到" {
		t.Fatalf("EffectiveInstantReply() = %+v, want enabled with content 收到", got)
	}
}

func TestEffectiveInstantReply_FallsBackToGlobal(t *testing.T) {
	cfg := &Config{
		InstantReply: InstantReplyConfig{Enabled: boolPtr(true), Content: "global"},
	}
	got := EffectiveInstantReply(cfg, &ProjectConfig{})
	if got.Enabled == nil || !*got.Enabled || got.Content != "global" {
		t.Fatalf("EffectiveInstantReply() = %+v, want global setting", got)
	}
}
