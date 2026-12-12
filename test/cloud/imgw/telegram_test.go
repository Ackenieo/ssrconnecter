package imgw_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/imgw"
	c "github.com/machine-mesh/mesh/contracts"
)

func TestTelegramHTTPClientAdapter(t *testing.T) {
	const token = "12345:secret-token"
	var mu sync.Mutex
	var calls []string
	var answered []string
	var pollStep atomic.Int32
	cfmID := c.NewConfirmID()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/bot"+token+"/") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		method := strings.TrimPrefix(r.URL.Path, "/bot"+token+"/")
		mu.Lock()
		calls = append(calls, method)
		mu.Unlock()

		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")

		switch method {
		case "sendMessage":
			if markup, ok := body["reply_markup"]; ok && markup != nil {
				raw, _ := json.Marshal(markup)
				if !strings.Contains(string(raw), "approve:"+string(cfmID)) || !strings.Contains(string(raw), "deny:"+string(cfmID)) {
					t.Errorf("unexpected inline keyboard markup: %s", string(raw))
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":     true,
				"result": map[string]any{"message_id": 42, "chat": map[string]any{"id": 777}},
			})
		case "editMessageText":
			if body["text"] == "unchanged" {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":          false,
					"error_code":  400,
					"description": "Bad Request: message is not modified",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": 42}})
		case "answerCallbackQuery":
			mu.Lock()
			if id, ok := body["callback_query_id"].(string); ok {
				answered = append(answered, id)
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": true})
		case "getUpdates":
			step := pollStep.Add(1)
			if step == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok": true,
					"result": []any{
						map[string]any{
							"update_id": 10,
							"message": map[string]any{
								"message_id": 1,
								"from":       map[string]any{"id": 555},
								"chat":       map[string]any{"id": 777},
								"text":       "/task@mesh_bot deploy api",
							},
						},
						map[string]any{
							"update_id": 11,
							"callback_query": map[string]any{
								"id":   "cb_1",
								"from": map[string]any{"id": 555},
								"message": map[string]any{
									"message_id": 42,
									"chat":       map[string]any{"id": 777},
								},
								"data": "approve:" + string(cfmID),
							},
						},
					},
				})
				return
			}
			if off, _ := body["offset"].(float64); int64(off) != 12 {
				t.Errorf("expected offset=12 on next poll, got %v", body["offset"])
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": []any{}})
		default:
			t.Errorf("unexpected method %s", method)
		}
	}))
	defer srv.Close()

	im := imgw.NewTelegram(token, srv.URL, srv.Client())
	ctx := context.Background()

	chat := c.IMChat{Platform: "telegram", ChatID: "777"}
	ref, err := im.Send(ctx, chat, "hello")
	if err != nil || ref.MessageID != "42" {
		t.Fatalf("Send failed: ref=%+v err=%v", ref, err)
	}
	if err := im.Edit(ctx, ref, "updated"); err != nil {
		t.Fatalf("Edit failed: %v", err)
	}
	if err := im.Edit(ctx, ref, "unchanged"); err != nil {
		t.Fatalf("Edit not-modified should be nil, got %v", err)
	}
	if _, err := im.AskConfirm(ctx, c.ConfirmPrompt{Confirm: cfmID, Chat: chat, Text: "Promote?"}); err != nil {
		t.Fatalf("AskConfirm failed: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	var inbounds []c.IMInbound
	gotSecond := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- im.Run(runCtx, func(_ context.Context, in c.IMInbound) {
			inbounds = append(inbounds, in)
			if len(inbounds) == 2 {
				close(gotSecond)
				cancel()
			}
		})
	}()

	select {
	case <-gotSecond:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Telegram updates")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if len(inbounds) != 2 {
		t.Fatalf("expected 2 inbounds, got %d", len(inbounds))
	}
	if inbounds[0].Command != "task" || inbounds[0].Args != "deploy api" || inbounds[0].From.UserID != "555" {
		t.Fatalf("unexpected command inbound: %+v", inbounds[0])
	}
	if inbounds[1].Confirm != cfmID || !inbounds[1].Approved || inbounds[1].Chat.ChatID != "777" {
		t.Fatalf("unexpected callback inbound: %+v", inbounds[1])
	}

	mu.Lock()
	defer mu.Unlock()
	if len(answered) != 1 || answered[0] != "cb_1" {
		t.Fatalf("expected answerCallbackQuery for cb_1, got %v", answered)
	}
	if len(calls) < 5 {
		t.Fatalf("expected Telegram API calls, got %v", calls)
	}

	// Token must never appear in error messages on auth failure.
	badIM := imgw.NewTelegram("bad-secret-token", srv.URL, srv.Client())
	_, err = badIM.Send(ctx, chat, "hi")
	if !c.IsCode(err, c.CodeUnauthenticated) || strings.Contains(err.Error(), "bad-secret-token") {
		t.Fatalf("expected sanitized CodeUnauthenticated, got %v", err)
	}
}
