package qq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"github.com/gorilla/websocket"
)

func TestStartFailureRedactsURLAndKeepsCause(t *testing.T) {
	const sentinel = "SENTINEL_QQ_QUERY"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	p := &Platform{wsURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/private?token=" + sentinel}
	err := p.Start(nil)
	if err == nil || strings.Contains(err.Error(), sentinel) || !strings.Contains(err.Error(), "bad handshake") {
		t.Fatalf("unsafe or unhelpful websocket error: %v", err)
	}
}

func TestPlatform_Name(t *testing.T) {
	p := &Platform{}
	if got := p.Name(); got != "qq" {
		t.Errorf("Name() = %q, want %q", got, "qq")
	}
}

func TestNew_DefaultWSURL(t *testing.T) {
	p, err := New(map[string]any{})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.wsURL != "ws://127.0.0.1:3001" {
		t.Errorf("wsURL = %q, want %q", platform.wsURL, "ws://127.0.0.1:3001")
	}
}

func TestNew_CustomWSURL(t *testing.T) {
	p, err := New(map[string]any{
		"ws_url": "ws://example.com:8080",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.wsURL != "ws://example.com:8080" {
		t.Errorf("wsURL = %q, want %q", platform.wsURL, "ws://example.com:8080")
	}
}

func TestNew_WithToken(t *testing.T) {
	p, err := New(map[string]any{
		"token": "my-secret-token",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.token != "my-secret-token" {
		t.Errorf("token = %q, want %q", platform.token, "my-secret-token")
	}
}

func TestNew_WithInstanceID(t *testing.T) {
	p, err := New(map[string]any{
		"instance_id": "qq2",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if platform := p.(*Platform); platform.instanceID != "qq2" {
		t.Errorf("instanceID = %q, want %q", platform.instanceID, "qq2")
	}
}

func TestNew_RejectsInvalidInstanceID(t *testing.T) {
	if _, err := New(map[string]any{"instance_id": "qq:2"}); err == nil {
		t.Fatal("New() accepted an instance_id containing ':'")
	}
}

func TestReconstructReplyCtx_UsesInstanceID(t *testing.T) {
	p := &Platform{instanceID: "qq2"}
	ctx, err := p.ReconstructReplyCtx("qq2:990000000000001:990000000100001")
	if err != nil {
		t.Fatalf("ReconstructReplyCtx() error = %v", err)
	}
	rctx := ctx.(*replyContext)
	if rctx.messageType != "group" || rctx.groupID != 990000000000001 || rctx.userID != 990000000100001 {
		t.Fatalf("unexpected reply context: %+v", rctx)
	}
	if _, err := p.ReconstructReplyCtx("qq:990000000100001"); err == nil {
		t.Fatal("qq2 platform accepted the default qq namespace")
	}
}

func TestNew_WithAllowFrom(t *testing.T) {
	p, err := New(map[string]any{
		"allow_from": "user1,user2,*",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.allowFrom != "user1,user2,*" {
		t.Errorf("allowFrom = %q, want %q", platform.allowFrom, "user1,user2,*")
	}
}

func TestNew_WithGroupAllowFrom(t *testing.T) {
	p, err := New(map[string]any{
		"group_allow_from": "990000000000003, 2000000000",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.groupAllowFrom != "990000000000003, 2000000000" {
		t.Errorf("groupAllowFrom = %q, want %q", platform.groupAllowFrom, "990000000000003, 2000000000")
	}
}

func TestNew_WithPrivateAllowFrom(t *testing.T) {
	p, err := New(map[string]any{
		"private_allow_from": "990000000100001",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.privateAllowFrom != "990000000100001" {
		t.Errorf("privateAllowFrom = %q, want %q", platform.privateAllowFrom, "990000000100001")
	}
}

func TestNew_WithGroupMentionOverrides(t *testing.T) {
	p, err := New(map[string]any{
		"group_require_mention":   "990000000000003",
		"group_no_mention":        "990000000000004",
		"group_thinking_messages": "990000000000001",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.groupRequireMention != "990000000000003" {
		t.Errorf("groupRequireMention = %q, want %q", platform.groupRequireMention, "990000000000003")
	}
	if platform.groupNoMention != "990000000000004" {
		t.Errorf("groupNoMention = %q, want %q", platform.groupNoMention, "990000000000004")
	}
	if platform.groupThinkingMessages != "990000000000001" {
		t.Errorf("groupThinkingMessages = %q, want %q", platform.groupThinkingMessages, "990000000000001")
	}
}

func TestHandleMessage_GroupThinkingOverride(t *testing.T) {
	tests := []struct {
		name      string
		groupID   int64
		wantShown bool
	}{
		{name: "configured group shows thinking", groupID: 990000000000001, wantShown: true},
		{name: "other group inherits project setting", groupID: 990000000000002, wantShown: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got *core.Message
			p := &Platform{
				selfID:                12345,
				instanceID:            "qq2",
				groupAllowFrom:        "990000000000001,990000000000002",
				groupNoMention:        "990000000000001",
				groupThinkingMessages: "990000000000001",
				shareSessionInChannel: true,
			}
			p.handler = func(_ core.Platform, msg *core.Message) {
				got = msg
			}
			p.groupNameCache.Store(strconv.FormatInt(tt.groupID, 10), "测试群")
			p.handleMessage(map[string]any{
				"post_type":    "message",
				"message_type": "group",
				"group_id":     float64(tt.groupID),
				"user_id":      float64(990000000100001),
				"message_id":   float64(7001),
				"time":         float64(time.Now().Unix()),
				"sender":       map[string]any{"nickname": "测试用户"},
				"message": []any{
					map[string]any{"type": "text", "data": map[string]any{"text": "测试"}},
				},
			})
			if got == nil {
				t.Fatal("handleMessage() did not dispatch the group message")
			}
			if gotShown := got.ThinkingMessages != nil && *got.ThinkingMessages; gotShown != tt.wantShown {
				t.Errorf("ThinkingMessages shown = %v, want %v", gotShown, tt.wantShown)
			}
		})
	}
}

func TestNew_WithGroupUserAllowFrom(t *testing.T) {
	p, err := New(map[string]any{
		"group_user_allow_from": "990000000000001=*;2000000000=990000000100001",
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if platform.groupUserAllowFrom != "990000000000001=*;2000000000=990000000100001" {
		t.Errorf("groupUserAllowFrom = %q", platform.groupUserAllowFrom)
	}
}

func TestPlatform_IsGroupAllowed(t *testing.T) {
	tests := []struct {
		name   string
		config string
		group  int64
		want   bool
	}{
		{name: "empty allows all", config: "", group: 990000000000003, want: true},
		{name: "wildcard allows all", config: "*", group: 990000000000003, want: true},
		{name: "exact match", config: "990000000000003", group: 990000000000003, want: true},
		{name: "list match with whitespace", config: "111, 990000000000003, 222", group: 990000000000003, want: true},
		{name: "not in list", config: "111,222", group: 990000000000003, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{groupAllowFrom: tt.config}
			if got := p.isGroupAllowed(tt.group); got != tt.want {
				t.Errorf("isGroupAllowed(%d) = %v, want %v", tt.group, got, tt.want)
			}
		})
	}
}

func TestPlatform_IsGroupSenderAllowed(t *testing.T) {
	tests := []struct {
		name      string
		allowFrom string
		rules     string
		group     int64
		user      int64
		want      bool
	}{
		{name: "fallback wildcard", allowFrom: "*", user: 10001, want: true},
		{name: "fallback owner only", allowFrom: "990000000100001", user: 990000000100001, want: true},
		{name: "fallback rejects other", allowFrom: "990000000100001", user: 10001, want: false},
		{name: "group wildcard", allowFrom: "990000000100001", rules: "990000000000001=*", group: 990000000000001, user: 10001, want: true},
		{name: "owner-only group allows owner", allowFrom: "*", rules: "2000000000=990000000100001", group: 2000000000, user: 990000000100001, want: true},
		{name: "owner-only group rejects other", allowFrom: "*", rules: "2000000000=990000000100001", group: 2000000000, user: 10001, want: false},
		{name: "multiple users with whitespace", allowFrom: "*", rules: "2000000000=990000000100001, 10002", group: 2000000000, user: 10002, want: true},
		{name: "unlisted group falls back", allowFrom: "990000000100001", rules: "2000000000=*", group: 3000000000, user: 10001, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{allowFrom: tt.allowFrom, groupUserAllowFrom: tt.rules}
			if got := p.isGroupSenderAllowed(tt.group, tt.user); got != tt.want {
				t.Errorf("isGroupSenderAllowed(%d, %d) = %v, want %v", tt.group, tt.user, got, tt.want)
			}
		})
	}
}

func TestPlatform_RequiresMention(t *testing.T) {
	tests := []struct {
		name     string
		global   bool
		required string
		no       string
		group    int64
		want     bool
	}{
		{name: "global false default", global: false, group: 990000000000003, want: false},
		{name: "global true default", global: true, group: 990000000000003, want: true},
		{name: "required override wins over global false", global: false, required: "990000000000003", group: 990000000000003, want: true},
		{name: "no mention override wins over global true", global: true, no: "990000000000004", group: 990000000000004, want: false},
		{name: "unlisted group uses global", global: true, required: "990000000000003", no: "990000000000004", group: 3000000000, want: true},
		{name: "required list takes precedence on conflict", global: false, required: "990000000000003", no: "990000000000003", group: 990000000000003, want: true},
		{name: "wildcard no mention", global: true, no: "*", group: 990000000000004, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{
				requireMention:      tt.global,
				groupRequireMention: tt.required,
				groupNoMention:      tt.no,
			}
			if got := p.requiresMention(tt.group); got != tt.want {
				t.Errorf("requiresMention(%d) = %v, want %v", tt.group, got, tt.want)
			}
		})
	}
}

func TestPlatform_IsPrivateAllowed(t *testing.T) {
	tests := []struct {
		name      string
		allowFrom string
		private   string
		user      int64
		want      bool
	}{
		{name: "fallback allows listed user", allowFrom: "990000000100001", private: "", user: 990000000100001, want: true},
		{name: "fallback rejects other user", allowFrom: "990000000100001", private: "", user: 10001, want: false},
		{name: "private override allows listed user", allowFrom: "*", private: "990000000100001", user: 990000000100001, want: true},
		{name: "private override rejects other user", allowFrom: "*", private: "990000000100001", user: 10001, want: false},
		{name: "private wildcard allows all", allowFrom: "990000000100001", private: "*", user: 10001, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Platform{allowFrom: tt.allowFrom, privateAllowFrom: tt.private}
			if got := p.isPrivateAllowed(tt.user); got != tt.want {
				t.Errorf("isPrivateAllowed(%d) = %v, want %v", tt.user, got, tt.want)
			}
		})
	}
}

func TestNew_ShareSessionInChannel(t *testing.T) {
	p, err := New(map[string]any{
		"share_session_in_channel": true,
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	platform := p.(*Platform)
	if !platform.shareSessionInChannel {
		t.Error("shareSessionInChannel = false, want true")
	}
}

func TestBuildGroupUploadMessage(t *testing.T) {
	msg, ok := buildGroupUploadMessage(map[string]any{
		"post_type":   "notice",
		"notice_type": "group_upload",
		"group_id":    float64(990000000000002),
		"user_id":     float64(990000000100001),
		"time":        float64(1798079000),
		"file": map[string]any{
			"id":    "file-uuid-1",
			"name":  "文档.md",
			"size":  float64(1234),
			"busid": float64(102),
		},
	})
	if !ok {
		t.Fatal("buildGroupUploadMessage() returned ok=false")
	}
	if msg["post_type"] != "message" || msg["message_type"] != "group" {
		t.Fatalf("unexpected message shape: %#v", msg)
	}
	if !msg["_qq_group_upload"].(bool) {
		t.Fatal("file upload marker is missing")
	}
	if jsonInt64(msg, "group_id") != 990000000000002 || jsonInt64(msg, "user_id") != 990000000100001 {
		t.Fatalf("group/user not preserved: %#v", msg)
	}
	segments, ok := msg["message"].([]any)
	if !ok || len(segments) != 1 {
		t.Fatalf("unexpected message segments: %#v", msg["message"])
	}
	segment := segments[0].(map[string]any)
	data := segment["data"].(map[string]any)
	if segment["type"] != "file" || data["file_id"] != "file-uuid-1" || data["name"] != "文档.md" {
		t.Fatalf("unexpected file segment: %#v", segment)
	}
}

func TestBuildGroupUploadMessage_RejectsMissingFile(t *testing.T) {
	if _, ok := buildGroupUploadMessage(map[string]any{
		"group_id": float64(1),
		"user_id":  float64(2),
		"file":     map[string]any{"name": "missing-id.md"},
	}); ok {
		t.Fatal("buildGroupUploadMessage() accepted a file without an id")
	}
}

func TestFormatQuotedOneBotMessage(t *testing.T) {
	got := formatQuotedOneBotMessage(map[string]any{
		"sender": map[string]any{"nickname": "测试用户", "user_id": float64(990000000100001)},
		"message": []any{
			map[string]any{"type": "text", "data": map[string]any{"text": "请参考 "}},
			map[string]any{"type": "file", "data": map[string]any{"name": "原文档.docx"}},
			map[string]any{"type": "image", "data": map[string]any{}},
		},
	})
	want := "[引用消息｜测试用户]\n请参考 [文件 原文档.docx][图片]"
	if got != want {
		t.Fatalf("formatQuotedOneBotMessage() = %q, want %q", got, want)
	}
}

func TestOneBotIDString(t *testing.T) {
	tests := []struct {
		value any
		want  string
	}{
		{value: "12345", want: "12345"},
		{value: float64(990000000100001), want: "990000000100001"},
		{value: nil, want: ""},
	}
	for _, tt := range tests {
		if got := oneBotIDString(tt.value); got != tt.want {
			t.Errorf("oneBotIDString(%#v) = %q, want %q", tt.value, got, tt.want)
		}
	}
}

// verify Platform implements core.Platform
var _ core.Platform = (*Platform)(nil)

// TestStart_FetchesSelfIDWithoutTimeout verifies that Start() completes
// promptly with selfID populated from the get_login_info OneBot API call.
// Regression for a bug where Start invoked callAPI BEFORE launching readLoop,
// so the API response had no consumer and callAPI always timed out after 15s
// — leaving selfID=0 and disabling the self-message filter in handleMessage.
func TestStart_FetchesSelfIDWithoutTimeout(t *testing.T) {
	const botUserID = 999999

	upgrader := websocket.Upgrader{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			var req map[string]any
			if err := json.Unmarshal(msg, &req); err != nil {
				continue
			}
			if req["action"] == "get_login_info" {
				echo, _ := req["echo"].(string)
				resp := map[string]any{
					"status":  "ok",
					"retcode": 0,
					"echo":    echo,
					"data":    map[string]any{"user_id": botUserID, "nickname": "TestBot"},
				}
				raw, _ := json.Marshal(resp)
				_ = c.WriteMessage(websocket.TextMessage, raw)
			}
		}
	}))
	defer ts.Close()

	p := &Platform{
		wsURL: "ws" + strings.TrimPrefix(ts.URL, "http"),
	}

	done := make(chan error, 1)
	go func() {
		done <- p.Start(func(core.Platform, *core.Message) {})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = p.Stop()
		t.Fatal("Start did not complete within 5s; readLoop likely starts after callAPI, so get_login_info never gets a response")
	}
	defer p.Stop()

	if p.selfID != botUserID {
		t.Errorf("selfID = %d, want %d (self-message filter would be disabled)", p.selfID, botUserID)
	}
}

func TestNew_RequireMentionDefaultsTrue(t *testing.T) {
	p, err := New(map[string]any{})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !p.(*Platform).requireMention {
		t.Error("requireMention should default to true")
	}
}

func TestNew_RequireMentionFalse(t *testing.T) {
	p, err := New(map[string]any{"require_mention": false})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if p.(*Platform).requireMention {
		t.Error("requireMention should be false when explicitly configured")
	}
}

func TestMessageMentionsSelf(t *testing.T) {
	p := &Platform{selfID: 12345}
	cases := []struct {
		name    string
		message any
		want    bool
	}{
		{"array at self", []any{map[string]any{"type": "at", "data": map[string]any{"qq": "12345"}}}, true},
		{"array at all", []any{map[string]any{"type": "at", "data": map[string]any{"qq": "all"}}}, true},
		{"array at other", []any{map[string]any{"type": "at", "data": map[string]any{"qq": "99999"}}}, false},
		{"array no at", []any{map[string]any{"type": "text", "data": map[string]any{"text": "hello"}}}, false},
		{"cq string at self", "[CQ:at,qq=12345] hello", true},
		{"cq string at all", "[CQ:at,qq=all] hello", true},
		{"cq string no at", "hello", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := map[string]any{"message": tc.message}
			if got := p.messageMentionsSelf(payload); got != tc.want {
				t.Errorf("messageMentionsSelf() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMessageMentionsSelf_FailsOpenWithoutSelfID(t *testing.T) {
	p := &Platform{} // selfID unknown
	if !p.messageMentionsSelf(map[string]any{"message": []any{}}) {
		t.Error("should fail open (return true) when selfID is unknown")
	}
}
