package core

import "testing"

func TestResolveThinkingMessages(t *testing.T) {
	enabled := true
	disabled := false
	tests := []struct {
		name    string
		project bool
		message *bool
		want    bool
	}{
		{name: "inherit enabled", project: true, want: true},
		{name: "inherit disabled", project: false, want: false},
		{name: "message enables quiet project", project: false, message: &enabled, want: true},
		{name: "message disables full project", project: true, message: &disabled, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveThinkingMessages(tt.project, tt.message); got != tt.want {
				t.Fatalf("resolveThinkingMessages(%v, %v) = %v, want %v", tt.project, tt.message, got, tt.want)
			}
		})
	}
}

func TestShouldShowThinking(t *testing.T) {
	e := &Engine{display: DisplayCfg{
		ThinkingMessages:    true,
		ThinkingSources:     map[string]bool{"commentary": true},
		ThinkingMaxMessages: 2,
	}}
	tests := []struct {
		name    string
		enabled bool
		kind    ThinkingKind
		shown   int
		want    bool
	}{
		{name: "commentary first", enabled: true, kind: ThinkingKindCommentary, shown: 0, want: true},
		{name: "commentary second", enabled: true, kind: ThinkingKindCommentary, shown: 1, want: true},
		{name: "commentary capped", enabled: true, kind: ThinkingKindCommentary, shown: 2, want: false},
		{name: "reasoning filtered", enabled: true, kind: ThinkingKindReasoning, shown: 0, want: false},
		{name: "disabled overrides source", enabled: false, kind: ThinkingKindCommentary, shown: 0, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := e.shouldShowThinking(tt.enabled, tt.kind, tt.shown); got != tt.want {
				t.Fatalf("shouldShowThinking(%v, %q, %d) = %v, want %v", tt.enabled, tt.kind, tt.shown, got, tt.want)
			}
		})
	}
}
