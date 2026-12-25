package config

import (
	"reflect"
	"testing"
)

func TestEffectiveThinkingSources(t *testing.T) {
	cfg := &Config{Display: DisplayConfig{ThinkingSources: []string{" Reasoning ", "commentary", "commentary"}}}
	project := &ProjectConfig{Display: &DisplayConfig{ThinkingSources: []string{"commentary"}}}

	if got, want := EffectiveThinkingSources(cfg, nil), []string{"reasoning", "commentary"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("global sources = %v, want %v", got, want)
	}
	if got, want := EffectiveThinkingSources(cfg, project), []string{"commentary"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("project sources = %v, want %v", got, want)
	}
}

func TestEffectiveThinkingMaxMessages(t *testing.T) {
	global := 3
	projectCap := 2
	cfg := &Config{Display: DisplayConfig{ThinkingMaxMessages: &global}}
	project := &ProjectConfig{Display: &DisplayConfig{ThinkingMaxMessages: &projectCap}}

	if got := EffectiveThinkingMaxMessages(cfg, nil); got != 3 {
		t.Fatalf("global max = %d, want 3", got)
	}
	if got := EffectiveThinkingMaxMessages(cfg, project); got != 2 {
		t.Fatalf("project max = %d, want 2", got)
	}
	if got := EffectiveThinkingMaxMessages(&Config{}, nil); got != 0 {
		t.Fatalf("default max = %d, want unlimited (0)", got)
	}
}
