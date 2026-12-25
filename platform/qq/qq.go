package qq

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/gorilla/websocket"
)

func init() {
	core.RegisterPlatform("qq", New)
}

var errNotConnected = errors.New("qq: not connected")

// Platform connects to a OneBot v11 implementation (NapCat, LLOneBot, etc.)
// via forward WebSocket. It receives message events and sends messages back
// through the same WS connection.
type Platform struct {
	wsURL                 string // e.g. "ws://127.0.0.1:3001"
	token                 string // optional access_token
	instanceID            string // session namespace; defaults to "qq"
	allowFrom             string // comma-separated user IDs or "*"
	privateAllowFrom      string // private-chat sender IDs; empty falls back to allow_from
	groupAllowFrom        string // comma-separated group IDs or "*"; empty allows all groups
	groupUserAllowFrom    string // per-group sender rules: "groupID=user1,user2;groupID2=*"
	groupRequireMention   string // comma-separated group IDs that always require a bot mention
	groupNoMention        string // comma-separated group IDs that never require a bot mention
	groupThinkingMessages string // comma-separated group IDs that display agent thinking
	requireMention        bool   // group chats: only react when the bot is @-mentioned (default true)
	shareSessionInChannel bool
	handler               core.MessageHandler
	conn                  *websocket.Conn
	connMu                sync.RWMutex // protects conn across Start, reconnect, Send, and Stop
	mu                    sync.Mutex   // serializes WebSocket writes without blocking Stop's Close
	echoSeq               atomic.Int64
	echoCh                sync.Map // echo -> chan json.RawMessage
	cancel                context.CancelFunc
	selfID                int64
	dedup                 core.MessageDedup
	groupNameCache        sync.Map // groupID -> group name
	httpURL               string   // OneBot HTTP API URL, e.g. "http://127.0.0.1:3000"
	sendViaHTTP           bool     // route text Send() through httpURL instead of WS (opt-in, default false)
}

func New(opts map[string]any) (core.Platform, error) {
	wsURL, _ := opts["ws_url"].(string)
	if wsURL == "" {
		wsURL = "ws://127.0.0.1:3001"
	}
	token, _ := opts["token"].(string)
	instanceID, _ := opts["instance_id"].(string)
	instanceID = strings.TrimSpace(instanceID)
	if instanceID == "" {
		instanceID = "qq"
	}
	if strings.ContainsAny(instanceID, ": \t\r\n") {
		return nil, fmt.Errorf("qq: instance_id must not contain ':' or whitespace")
	}
	allowFrom, _ := opts["allow_from"].(string)
	privateAllowFrom, _ := opts["private_allow_from"].(string)
	groupAllowFrom, _ := opts["group_allow_from"].(string)
	groupUserAllowFrom, _ := opts["group_user_allow_from"].(string)
	groupRequireMention, _ := opts["group_require_mention"].(string)
	groupNoMention, _ := opts["group_no_mention"].(string)
	groupThinkingMessages, _ := opts["group_thinking_messages"].(string)
	shareSessionInChannel, _ := opts["share_session_in_channel"].(bool)

	// require_mention: in group chats only react when the bot is @-mentioned.
	// Defaults to true (consistent with the feishu platform); set false to
	// process every group message like earlier versions did.
	requireMention := true
	if v, ok := opts["require_mention"].(bool); ok {
		requireMention = v
	}

	core.CheckAllowFrom("qq", allowFrom)

	httpURL, _ := opts["http_url"].(string)
	httpURL = strings.TrimRight(httpURL, "/")

	// send_via_http: send text replies through the OneBot HTTP API instead of
	// the WebSocket. WS calls share the event readLoop and have a fixed 15s
	// timeout, which long group replies can exceed (#1474). Opt-in; requires
	// http_url, otherwise text sends keep using the WebSocket.
	sendViaHTTP, _ := opts["send_via_http"].(bool)
	if sendViaHTTP && httpURL == "" {
		slog.Warn("qq: send_via_http is enabled but http_url is not configured; text messages will be sent over WebSocket")
	}

	return &Platform{
		wsURL:                 wsURL,
		token:                 token,
		instanceID:            instanceID,
		allowFrom:             allowFrom,
		privateAllowFrom:      privateAllowFrom,
		groupAllowFrom:        groupAllowFrom,
		groupUserAllowFrom:    groupUserAllowFrom,
		groupRequireMention:   groupRequireMention,
		groupNoMention:        groupNoMention,
		groupThinkingMessages: groupThinkingMessages,
		requireMention:        requireMention,
		shareSessionInChannel: shareSessionInChannel,
		httpURL:               httpURL,
		sendViaHTTP:           sendViaHTTP,
	}, nil
}

func (p *Platform) Name() string { return "qq" }

func (p *Platform) Start(handler core.MessageHandler) error {
	p.handler = handler

	header := http.Header{}
	if p.token != "" {
		header.Set("Authorization", "Bearer "+p.token)
	}

	conn, _, err := websocket.DefaultDialer.Dial(p.wsURL, header)
	if err != nil {
		return fmt.Errorf("qq: ws connect failed (%s): %s", core.RedactURL(p.wsURL), core.SafeError(err, p.token))
	}
	p.connMu.Lock()
	p.conn = conn
	p.connMu.Unlock()

	slog.Info("qq: connected to OneBot", "url", core.RedactURL(p.wsURL))

	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel

	// Start readLoop BEFORE callAPI: callAPI's response is routed by readLoop,
	// so calling it first would always time out after 15s and leave selfID=0,
	// which disables the self-message filter in handleMessage and lets the bot
	// respond to its own messages.
	go p.readLoop(ctx)

	// Get bot self info
	if info, err := p.callAPI("get_login_info", nil); err == nil {
		if uid, ok := info["user_id"].(float64); ok {
			p.selfID = int64(uid)
		}
		nick, _ := info["nickname"].(string)
		slog.Info("qq: logged in", "qq", p.selfID, "nickname", nick)
	} else {
		slog.Warn("qq: get_login_info failed; self-message filter disabled until next reconnect", "error", err)
	}

	return nil
}

func (p *Platform) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		p.connMu.RLock()
		conn := p.conn
		p.connMu.RUnlock()
		if conn == nil {
			if ctx.Err() != nil {
				return
			}
			p.reconnect(ctx)
			continue
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("qq: ws read error, reconnecting...", "error", err)
			p.connMu.Lock()
			if p.conn == conn {
				p.conn = nil
			}
			p.connMu.Unlock()
			_ = conn.Close()
			p.reconnect(ctx)
			continue
		}

		var payload map[string]any
		if json.Unmarshal(raw, &payload) != nil {
			continue
		}

		// If this is an API response (has "echo" field), route to caller
		if echo, ok := payload["echo"].(string); ok {
			if ch, loaded := p.echoCh.LoadAndDelete(echo); loaded {
				if dataCh, ok := ch.(chan json.RawMessage); ok {
					dataCh <- raw
				}
			}
			continue
		}

		// Otherwise it's an event
		postType, _ := payload["post_type"].(string)
		if postType == "message" {
			p.handleMessage(payload)
		} else if postType == "notice" {
			noticeType, _ := payload["notice_type"].(string)
			if noticeType == "group_upload" {
				p.handleGroupUpload(payload)
			}
		}
	}
}

func (p *Platform) reconnect(ctx context.Context) {
	for i := 1; i <= 30; i++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(i) * 2 * time.Second):
		}
		header := http.Header{}
		if p.token != "" {
			header.Set("Authorization", "Bearer "+p.token)
		}
		conn, _, err := websocket.DefaultDialer.Dial(p.wsURL, header)
		if err != nil {
			slog.Warn("qq: reconnect attempt failed", "attempt", i, "error", core.SafeError(err, p.token))
			continue
		}
		p.connMu.Lock()
		if ctx.Err() != nil {
			p.connMu.Unlock()
			_ = conn.Close()
			return
		}
		p.conn = conn
		p.connMu.Unlock()
		slog.Info("qq: reconnected")
		return
	}
	slog.Error("qq: failed to reconnect after 30 attempts")
}

func (p *Platform) handleMessage(payload map[string]any) {
	msgType, _ := payload["message_type"].(string)
	userID := jsonInt64(payload, "user_id")
	groupID := jsonInt64(payload, "group_id")
	messageID := jsonInt64(payload, "message_id")

	if userID == p.selfID {
		return
	}

	if msgType == "group" && !p.isGroupAllowed(groupID) {
		slog.Debug("qq: ignoring group not in group_allow_from", "group_id", groupID)
		return
	}

	if ts, ok := payload["time"].(float64); ok && ts > 0 {
		if core.IsOldMessage(time.Unix(int64(ts), 0)) {
			slog.Debug("qq: ignoring old message after restart", "time", int64(ts))
			return
		}
	}

	msgIDStr := strconv.FormatInt(messageID, 10)
	if p.dedup.IsDuplicate(msgIDStr) {
		slog.Debug("qq: duplicate message ignored", "message_id", messageID)
		return
	}

	if msgType == "private" && !p.isPrivateAllowed(userID) {
		return
	}
	if msgType != "private" && !p.isGroupSenderAllowed(groupID, userID) {
		return
	}

	isFileUpload, _ := payload["_qq_group_upload"].(bool)
	if msgType == "group" && !isFileUpload && p.requiresMention(groupID) && !p.messageMentionsSelf(payload) {
		slog.Debug("qq: ignoring group message without bot mention", "group_id", groupID, "user_id", userID)
		return
	}

	// Extract sender info
	var userName string
	if sender, ok := payload["sender"].(map[string]any); ok {
		card, _ := sender["card"].(string)
		nick, _ := sender["nickname"].(string)
		if card != "" {
			userName = card
		} else {
			userName = nick
		}
	}

	// Parse message content from CQ message array or raw_message
	text, images, files, audio := p.parseMessage(payload, msgType, groupID)
	if text == "" && len(images) == 0 && len(files) == 0 && audio == nil {
		return
	}

	var sessionKey string
	prefix := p.instanceID
	if prefix == "" {
		prefix = "qq"
	}
	if msgType == "group" {
		if p.shareSessionInChannel {
			sessionKey = fmt.Sprintf("%s:g:%d", prefix, groupID)
		} else {
			sessionKey = fmt.Sprintf("%s:%d:%d", prefix, groupID, userID)
		}
	} else {
		sessionKey = fmt.Sprintf("%s:%d", prefix, userID)
	}

	rctx := &replyContext{
		messageType: msgType,
		userID:      userID,
		groupID:     groupID,
		messageID:   int32(messageID),
	}

	var chatName string
	if msgType == "group" {
		chatName = p.resolveGroupName(groupID)
	}

	msg := &core.Message{
		SessionKey: sessionKey,
		Platform:   "qq",
		MessageID:  strconv.FormatInt(messageID, 10),
		UserID:     strconv.FormatInt(userID, 10),
		UserName:   userName,
		ChatName:   chatName,
		Content:    text,
		Images:     images,
		Files:      files,
		Audio:      audio,
		ReplyCtx:   rctx,
	}
	if msgType == "group" && p.groupListContains(p.groupThinkingMessages, groupID) {
		showThinking := true
		msg.ThinkingMessages = &showThinking
	}

	slog.Debug("qq: message received", "type", msgType, "user", userID, "text_len", len(text))
	p.handler(p, msg)
}

// handleGroupUpload converts NapCat's group_upload notice into the same internal
// file message shape used for an inline OneBot file segment. File uploads are
// separate events in QQ and cannot carry an @mention, so they are exempt from
// the mention requirement after group and sender authorization succeeds.
func (p *Platform) handleGroupUpload(payload map[string]any) {
	msg, ok := buildGroupUploadMessage(payload)
	if !ok {
		return
	}
	slog.Info("qq: group file upload received",
		"group_id", jsonInt64(payload, "group_id"),
		"user_id", jsonInt64(payload, "user_id"))
	p.handleMessage(msg)
}

func buildGroupUploadMessage(payload map[string]any) (map[string]any, bool) {
	groupID := jsonInt64(payload, "group_id")
	userID := jsonInt64(payload, "user_id")
	fileInfo, ok := payload["file"].(map[string]any)
	if !ok || groupID == 0 || userID == 0 {
		return nil, false
	}
	fileID, _ := fileInfo["id"].(string)
	name, _ := fileInfo["name"].(string)
	if fileID == "" || name == "" {
		return nil, false
	}

	h := fnv.New32a()
	_, _ = h.Write([]byte(fmt.Sprintf("%d:%d:%s", groupID, userID, fileID)))
	messageID := int64(h.Sum32() & 0x7fffffff)
	messageTime, _ := payload["time"].(float64)
	if messageTime == 0 {
		messageTime = float64(time.Now().Unix())
	}

	return map[string]any{
		"post_type":        "message",
		"message_type":     "group",
		"group_id":         float64(groupID),
		"user_id":          float64(userID),
		"message_id":       float64(messageID),
		"time":             messageTime,
		"sender":           map[string]any{"nickname": strconv.FormatInt(userID, 10)},
		"raw_message":      "[群文件] " + name,
		"_qq_group_upload": true,
		"message": []any{
			map[string]any{
				"type": "file",
				"data": map[string]any{
					"file":    name,
					"file_id": fileID,
					"name":    name,
				},
			},
		},
	}, true
}

func (p *Platform) parseMessage(payload map[string]any, msgType string, groupID int64) (string, []core.ImageAttachment, []core.FileAttachment, *core.AudioAttachment) {
	var textParts []string
	var images []core.ImageAttachment
	var files []core.FileAttachment
	var audio *core.AudioAttachment

	// OneBot message can be array of segments or a string
	switch msg := payload["message"].(type) {
	case []any:
		for _, seg := range msg {
			s, ok := seg.(map[string]any)
			if !ok {
				continue
			}
			segType, _ := s["type"].(string)
			data, _ := s["data"].(map[string]any)
			if data == nil {
				continue
			}

			switch segType {
			case "text":
				if text, ok := data["text"].(string); ok {
					textParts = append(textParts, text)
				}
			case "reply":
				if quoted := p.quotedMessageText(data); quoted != "" {
					// Keep quoted content visually separate from the sender's
					// current instruction so the agent can distinguish them.
					textParts = append(textParts, quoted+"\n\n")
				}
			case "image":
				if url, ok := data["url"].(string); ok && url != "" {
					imgData, mime, err := downloadFile(url)
					if err != nil {
						slog.Warn("qq: download image failed", "error", err)
						continue
					}
					images = append(images, core.ImageAttachment{
						MimeType: mime,
						Data:     imgData,
					})
				}
			case "record":
				if url, ok := data["url"].(string); ok && url != "" {
					audioData, _, err := downloadFile(url)
					if err != nil {
						slog.Warn("qq: download audio failed", "error", err)
						continue
					}
					format := "silk"
					if f, ok := data["file"].(string); ok {
						if strings.HasSuffix(f, ".amr") {
							format = "amr"
						} else if strings.HasSuffix(f, ".mp3") {
							format = "mp3"
						}
					}
					audio = &core.AudioAttachment{
						Data:   audioData,
						Format: format,
					}
				}
			case "file":
				name, _ := data["name"].(string)
				if name == "" {
					name, _ = data["file"].(string)
				}
				fileID, _ := data["file_id"].(string)
				if fileID == "" {
					fileID, _ = data["file"].(string)
				}

				slog.Info("qq: file segment received", "name", name, "file_id", fileID,
					"has_url", data["url"] != nil, "msg_type", msgType, "group_id", groupID)

				var downloaded bool

				// Step 1: Try direct URL from message segment (with longer timeout for large files)
				if url, ok := data["url"].(string); ok && url != "" {
					fileData, mime, err := downloadLargeFile(url)
					if err != nil {
						slog.Warn("qq: [step1] download file via segment URL failed", "error", err)
					} else {
						files = append(files, core.FileAttachment{
							MimeType: mime,
							Data:     fileData,
							FileName: name,
						})
						downloaded = true
						slog.Info("qq: [step1] file downloaded via segment URL", "name", name, "size", len(fileData))
					}
				}

				// Step 2: Get fresh direct link via NapCat API (CDN URLs expire / have download limits)
				// NapCat docs: params are STRINGS — group (not group_id), file_id
				if !downloaded && p.httpURL != "" && fileID != "" {
					var freshURL string
					if msgType == "group" && groupID != 0 {
						groupStr := strconv.FormatInt(groupID, 10)
						slog.Info("qq: [step2] trying get_group_file_url", "file_id", fileID, "group", groupStr)
						result, err := p.callHTTPAPI("get_group_file_url", map[string]any{
							"file_id":  fileID,
							"group_id": groupStr,
							// Older NapCat builds used "group"; keep it for compatibility.
							"group": groupStr,
						})
						if err == nil {
							freshURL, _ = result["url"].(string)
							slog.Info("qq: [step2] get_group_file_url returned", "has_url", freshURL != "")
						} else {
							slog.Warn("qq: [step2] get_group_file_url failed", "file_id", fileID, "error", err)
						}
					} else {
						slog.Info("qq: [step2] trying get_private_file_url", "file_id", fileID)
						result, err := p.callHTTPAPI("get_private_file_url", map[string]any{
							"file_id": fileID,
						})
						if err == nil {
							freshURL, _ = result["url"].(string)
						} else {
							slog.Warn("qq: [step2] get_private_file_url failed", "file_id", fileID, "error", err)
						}
					}
					if freshURL != "" {
						fileData, mime, err := downloadLargeFile(freshURL)
						if err == nil {
							files = append(files, core.FileAttachment{
								MimeType: mime,
								Data:     fileData,
								FileName: name,
							})
							downloaded = true
							slog.Info("qq: [step2] file downloaded via fresh URL", "name", name, "size", len(fileData))
						} else {
							slog.Warn("qq: [step2] download file via fresh URL failed", "error", err)
						}
					}
				}

				// Step 3: Last resort — get_file (downloads to NapCat local or returns base64)
				if !downloaded && p.httpURL != "" && fileID != "" {
					slog.Info("qq: [step3] trying get_file", "file_id", fileID)
					result, err := p.callHTTPAPI("get_file", map[string]any{"file_id": fileID})
					if err == nil {
						if fileURL, ok := result["url"].(string); ok && fileURL != "" {
							fileData, mime, err := downloadLargeFile(fileURL)
							if err == nil {
								files = append(files, core.FileAttachment{
									MimeType: mime,
									Data:     fileData,
									FileName: name,
								})
								downloaded = true
							}
						}
						if !downloaded {
							if b64Str, ok := result["base64"].(string); ok && b64Str != "" {
								if decoded, err := base64.StdEncoding.DecodeString(b64Str); err == nil {
									files = append(files, core.FileAttachment{
										MimeType: http.DetectContentType(decoded),
										Data:     decoded,
										FileName: name,
									})
									downloaded = true
								}
							}
						}
					} else {
						slog.Warn("qq: get_file API failed", "file_id", fileID, "error", err)
					}
				}

				if !downloaded {
					slog.Warn("qq: file segment could not be downloaded", "name", name)
				}
			case "at":
				// Ignore @mentions in parsed text
			}
		}
	default:
		// raw_message fallback (string with CQ codes)
		if raw, ok := payload["raw_message"].(string); ok {
			textParts = append(textParts, stripCQCodes(raw))
		}
	}

	return strings.TrimSpace(strings.Join(textParts, "")), images, files, audio
}

func (p *Platform) quotedMessageText(replyData map[string]any) string {
	id := oneBotIDString(replyData["id"])
	if id == "" {
		id = oneBotIDString(replyData["seq"])
	}
	if id == "" || p.httpURL == "" {
		return "[引用消息：无法读取]"
	}
	result, err := p.callHTTPAPI("get_msg", map[string]any{"message_id": id})
	if err != nil {
		slog.Warn("qq: get_msg for quoted message failed", "message_id", id, "error", err)
		return "[引用消息：无法读取]"
	}
	return formatQuotedOneBotMessage(result)
}

func oneBotIDString(v any) string {
	switch id := v.(type) {
	case string:
		return strings.TrimSpace(id)
	case float64:
		return strconv.FormatInt(int64(id), 10)
	case json.Number:
		return id.String()
	default:
		return ""
	}
}

func formatQuotedOneBotMessage(result map[string]any) string {
	senderName := ""
	if sender, ok := result["sender"].(map[string]any); ok {
		senderName, _ = sender["card"].(string)
		if senderName == "" {
			senderName, _ = sender["nickname"].(string)
		}
		if senderName == "" {
			senderName = oneBotIDString(sender["user_id"])
		}
	}
	if senderName == "" {
		senderName = oneBotIDString(result["user_id"])
	}

	parts := make([]string, 0, 6)
	switch message := result["message"].(type) {
	case []any:
		for _, rawSeg := range message {
			seg, ok := rawSeg.(map[string]any)
			if !ok {
				continue
			}
			segType, _ := seg["type"].(string)
			data, _ := seg["data"].(map[string]any)
			switch segType {
			case "text":
				if text, ok := data["text"].(string); ok {
					parts = append(parts, text)
				}
			case "at":
				name, _ := data["name"].(string)
				if name == "" {
					name = oneBotIDString(data["qq"])
				}
				if name != "" {
					parts = append(parts, "@"+name)
				}
			case "image":
				parts = append(parts, "[图片]")
			case "file":
				name, _ := data["name"].(string)
				if name == "" {
					name, _ = data["file"].(string)
				}
				parts = append(parts, "[文件 "+name+"]")
			case "record":
				parts = append(parts, "[语音]")
			case "video":
				parts = append(parts, "[视频]")
			case "face":
				parts = append(parts, "[表情]")
			}
		}
	case string:
		parts = append(parts, message)
	}

	content := strings.TrimSpace(strings.Join(parts, ""))
	if content == "" {
		content, _ = result["raw_message"].(string)
		content = strings.TrimSpace(stripCQCodes(content))
	}
	if content == "" {
		content = "[空消息]"
	}
	return fmt.Sprintf("[引用消息｜%s]\n%s", senderName, content)
}

// Reply sends a message as a reply to an incoming message.
func (p *Platform) Reply(ctx context.Context, replyCtx any, content string) error {
	return p.Send(ctx, replyCtx, content)
}

// Send sends a message to the conversation identified by replyCtx.
// Uses the WebSocket by default; when send_via_http is enabled and http_url
// is configured, it uses the OneBot HTTP API (see textSendCaller).
func (p *Platform) Send(ctx context.Context, replyCtx any, content string) error {
	rctx, ok := replyCtx.(*replyContext)
	if !ok {
		return fmt.Errorf("qq: invalid reply context")
	}

	params := map[string]any{
		"message": content,
	}
	call := p.textSendCaller()

	if rctx.messageType == "group" {
		params["group_id"] = rctx.groupID
		_, err := call("send_group_msg", params)
		return err
	}

	params["user_id"] = rctx.userID
	_, err := call("send_private_msg", params)
	return err
}

// textSendCaller picks the transport for text messages. The WebSocket path
// has a fixed 15s response timeout shared with inbound event traffic, which
// long replies can exceed (#1474); the HTTP path has its own connection and a
// 120s timeout. HTTP is used only when explicitly enabled, so the default
// behavior is unchanged.
func (p *Platform) textSendCaller() func(string, map[string]any) (map[string]any, error) {
	if p.sendViaHTTP && p.httpURL != "" {
		return p.callHTTPAPI
	}
	return p.callAPI
}

// SendImage sends an image to the conversation.
// Implements core.ImageSender.
func (p *Platform) SendImage(ctx context.Context, replyCtx any, img core.ImageAttachment) error {
	rctx, ok := replyCtx.(*replyContext)
	if !ok {
		return fmt.Errorf("qq: SendImage: invalid reply context type %T", replyCtx)
	}

	b64 := base64.StdEncoding.EncodeToString(img.Data)
	segments := []map[string]any{
		{"type": "image", "data": map[string]any{"file": "base64://" + b64}},
	}

	params := map[string]any{
		"message": segments,
	}

	if rctx.messageType == "group" {
		params["group_id"] = rctx.groupID
		_, err := p.callAPI("send_group_msg", params)
		if err != nil {
			return fmt.Errorf("qq: send image: %w", err)
		}
		return nil
	}

	params["user_id"] = rctx.userID
	_, err := p.callAPI("send_private_msg", params)
	if err != nil {
		return fmt.Errorf("qq: send image: %w", err)
	}
	return nil
}

var _ core.ImageSender = (*Platform)(nil)

func (p *Platform) Stop() error {
	if p.cancel != nil {
		p.cancel()
	}
	p.connMu.Lock()
	conn := p.conn
	p.conn = nil
	p.connMu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (p *Platform) resolveGroupName(groupID int64) string {
	if groupID == 0 {
		return ""
	}
	fallback := strconv.FormatInt(groupID, 10)
	if cached, ok := p.groupNameCache.Load(fallback); ok {
		return cached.(string)
	}
	result, err := p.callAPI("get_group_info", map[string]any{"group_id": groupID})
	if err != nil {
		slog.Debug("qq: resolve group name failed", "group_id", groupID, "error", err)
		return fallback
	}
	name, _ := result["group_name"].(string)
	if name != "" {
		p.groupNameCache.Store(fallback, name)
		return name
	}
	return fallback
}

// ── OneBot API call via WebSocket ───────────────────────────────

func (p *Platform) callAPI(action string, params map[string]any) (map[string]any, error) {
	seq := p.echoSeq.Add(1)
	echo := strconv.FormatInt(seq, 10)

	req := map[string]any{
		"action": action,
		"echo":   echo,
	}
	if params != nil {
		req["params"] = params
	}

	ch := make(chan json.RawMessage, 1)
	p.echoCh.Store(echo, ch)
	defer p.echoCh.Delete(echo)

	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	// Keep the write lock scoped to this call. The echo wait below must not
	// hold it, and a transport panic must not leave all later sends blocked.
	err = func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.connMu.RLock()
		conn := p.conn
		p.connMu.RUnlock()
		if conn == nil {
			return errNotConnected
		}
		return conn.WriteMessage(websocket.TextMessage, data)
	}()
	if err != nil {
		if errors.Is(err, errNotConnected) {
			return nil, err
		}
		return nil, fmt.Errorf("qq: ws write: %w", err)
	}

	select {
	case raw := <-ch:
		var resp struct {
			Status  string          `json:"status"`
			RetCode int             `json:"retcode"`
			Data    json.RawMessage `json:"data"`
		}
		if json.Unmarshal(raw, &resp) != nil {
			return nil, fmt.Errorf("qq: invalid API response")
		}
		if resp.RetCode != 0 {
			return nil, fmt.Errorf("qq: API %s failed (retcode=%d)", action, resp.RetCode)
		}
		var result map[string]any
		_ = json.Unmarshal(resp.Data, &result)
		return result, nil

	case <-time.After(15 * time.Second):
		return nil, fmt.Errorf("qq: API %s timeout", action)
	}
}

// callHTTPAPI calls a OneBot v11 HTTP endpoint (e.g. /upload_group_file).
// Used for file operations — avoids WebSocket message size limits and
// file-path issues across Windows/WSL/Docker boundaries.
// Requires http_url to be configured.
func (p *Platform) callHTTPAPI(action string, params map[string]any) (map[string]any, error) {
	if p.httpURL == "" {
		return nil, fmt.Errorf("qq: http_url not configured")
	}
	body, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	url := p.httpURL + "/" + action
	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.token != "" {
		req.Header.Set("Authorization", "Bearer "+p.token)
	}
	client := &http.Client{Timeout: 120 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("qq: HTTP %s failed: %w", action, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("qq: HTTP %s read body: %w", action, err)
	}

	var apiResp struct {
		Status  string          `json:"status"`
		RetCode int             `json:"retcode"`
		Data    json.RawMessage `json:"data"`
		Message string          `json:"message"`
	}
	if json.Unmarshal(raw, &apiResp) != nil {
		return nil, fmt.Errorf("qq: HTTP %s invalid response", action)
	}
	if apiResp.RetCode != 0 {
		return nil, fmt.Errorf("qq: HTTP %s failed (retcode=%d, msg=%s)", action, apiResp.RetCode, apiResp.Message)
	}
	var result map[string]any
	_ = json.Unmarshal(apiResp.Data, &result)
	return result, nil
}

// ── Helpers ─────────────────────────────────────────────────────

type replyContext struct {
	messageType string // "private" or "group"
	userID      int64
	groupID     int64
	messageID   int32
}

func (p *Platform) ReconstructReplyCtx(sessionKey string) (any, error) {
	// qq:{userID}, qq:{groupID}:{userID} or qq:g:{groupID}
	prefix := p.instanceID
	if prefix == "" {
		prefix = "qq"
	}
	parts := strings.SplitN(sessionKey, ":", 3)
	if len(parts) < 2 || parts[0] != prefix {
		return nil, fmt.Errorf("qq: invalid session key %q", sessionKey)
	}
	if len(parts) == 3 {
		if parts[1] == "g" {
			gid, _ := strconv.ParseInt(parts[2], 10, 64)
			return &replyContext{messageType: "group", groupID: gid}, nil
		}
		gid, _ := strconv.ParseInt(parts[1], 10, 64)
		uid, _ := strconv.ParseInt(parts[2], 10, 64)
		return &replyContext{messageType: "group", groupID: gid, userID: uid}, nil
	}
	uid, _ := strconv.ParseInt(parts[1], 10, 64)
	return &replyContext{messageType: "private", userID: uid}, nil
}

func (p *Platform) isAllowed(userID int64) bool {
	if p.allowFrom == "" || p.allowFrom == "*" {
		return true
	}
	uid := strconv.FormatInt(userID, 10)
	for _, allowed := range strings.Split(p.allowFrom, ",") {
		if strings.TrimSpace(allowed) == uid {
			return true
		}
	}
	return false
}

func (p *Platform) isGroupAllowed(groupID int64) bool {
	allowedGroups := strings.TrimSpace(p.groupAllowFrom)
	if allowedGroups == "" || allowedGroups == "*" {
		return true
	}
	return p.groupListContains(allowedGroups, groupID)
}

func (p *Platform) requiresMention(groupID int64) bool {
	if p.groupListContains(p.groupRequireMention, groupID) {
		return true
	}
	if p.groupListContains(p.groupNoMention, groupID) {
		return false
	}
	return p.requireMention
}

func (p *Platform) groupListContains(list string, groupID int64) bool {
	gid := strconv.FormatInt(groupID, 10)
	for _, item := range strings.Split(strings.TrimSpace(list), ",") {
		item = strings.TrimSpace(item)
		if item == "*" || item == gid {
			return true
		}
	}
	return false
}

func (p *Platform) isGroupSenderAllowed(groupID, userID int64) bool {
	rules := strings.TrimSpace(p.groupUserAllowFrom)
	if rules != "" {
		gid := strconv.FormatInt(groupID, 10)
		uid := strconv.FormatInt(userID, 10)
		for _, rule := range strings.Split(rules, ";") {
			parts := strings.SplitN(rule, "=", 2)
			if len(parts) != 2 || strings.TrimSpace(parts[0]) != gid {
				continue
			}
			for _, allowed := range strings.Split(parts[1], ",") {
				allowed = strings.TrimSpace(allowed)
				if allowed == "*" || allowed == uid {
					return true
				}
			}
			return false
		}
	}
	return p.isAllowed(userID)
}

func (p *Platform) isPrivateAllowed(userID int64) bool {
	if strings.TrimSpace(p.privateAllowFrom) == "" {
		return p.isAllowed(userID)
	}
	uid := strconv.FormatInt(userID, 10)
	for _, allowed := range strings.Split(p.privateAllowFrom, ",") {
		if strings.TrimSpace(allowed) == uid || strings.TrimSpace(allowed) == "*" {
			return true
		}
	}
	return false
}

// messageMentionsSelf reports whether a OneBot message payload @-mentions the
// bot itself (or @all). Used to gate group messages when require_mention is on.
// It fails open (returns true) when the bot's own id is unknown.
func (p *Platform) messageMentionsSelf(payload map[string]any) bool {
	if p.selfID == 0 {
		return true
	}
	self := strconv.FormatInt(p.selfID, 10)
	switch m := payload["message"].(type) {
	case []any:
		for _, seg := range m {
			segMap, ok := seg.(map[string]any)
			if !ok {
				continue
			}
			if t, _ := segMap["type"].(string); t != "at" {
				continue
			}
			data, _ := segMap["data"].(map[string]any)
			var q string
			switch v := data["qq"].(type) {
			case string:
				q = v
			case float64:
				q = strconv.FormatInt(int64(v), 10)
			}
			if q == self || q == "all" {
				return true
			}
		}
	case string:
		// CQ-code fallback for string-format OneBot implementations.
		if strings.Contains(m, "[CQ:at,qq="+self+"]") || strings.Contains(m, "[CQ:at,qq=all]") {
			return true
		}
	}
	return false
}

func jsonInt64(m map[string]any, key string) int64 {
	switch v := m[key].(type) {
	case float64:
		return int64(v)
	case json.Number:
		n, _ := v.Int64()
		return n
	}
	return 0
}

func stripCQCodes(s string) string {
	var result strings.Builder
	for len(s) > 0 {
		idx := strings.Index(s, "[CQ:")
		if idx < 0 {
			result.WriteString(s)
			break
		}
		result.WriteString(s[:idx])
		end := strings.Index(s[idx:], "]")
		if end < 0 {
			break
		}
		s = s[idx+end+1:]
	}
	return result.String()
}

func downloadLargeFile(url string) ([]byte, string, error) {
	client := &http.Client{Timeout: 120 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}

	mime := resp.Header.Get("Content-Type")
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return data, mime, nil
}

func downloadFile(url string) ([]byte, string, error) {
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}

	mime := resp.Header.Get("Content-Type")
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return data, mime, nil
}

// SendFile sends a file to the conversation.
// Implements core.FileSender.
//
// Uses base64-encoded file data to avoid file-path issues across
// Windows/WSL/Docker. Routes through NapCat HTTP API when configured
// (better for large files), falls back to WebSocket.
func (p *Platform) SendFile(ctx context.Context, replyCtx any, file core.FileAttachment) error {
	rctx, ok := replyCtx.(*replyContext)
	if !ok {
		return fmt.Errorf("qq: SendFile: invalid reply context type %T", replyCtx)
	}

	name := file.FileName
	if name == "" {
		name = "attachment"
	}

	b64data := "base64://" + base64.StdEncoding.EncodeToString(file.Data)

	// Pick API caller: prefer HTTP for large payloads, fall back to WebSocket.
	call := p.callAPI
	if p.httpURL != "" {
		call = p.callHTTPAPI
	}

	if rctx.messageType == "group" {
		_, err := call("upload_group_file", map[string]any{
			"group_id": rctx.groupID,
			"file":     b64data,
			"name":     name,
		})
		if err != nil {
			return fmt.Errorf("qq: SendFile group: %w", err)
		}
		return nil
	}

	// Private: use send_private_msg with file segment
	_, err := call("send_private_msg", map[string]any{
		"user_id": rctx.userID,
		"message": []map[string]any{
			{"type": "file", "data": map[string]any{"file": b64data, "name": name}},
		},
	})
	if err != nil {
		return fmt.Errorf("qq: SendFile private: %w", err)
	}
	return nil
}

var _ core.FileSender = (*Platform)(nil)
