package service

import (
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	"github.com/Wei-Shaw/sub2api/internal/pkg/kiro"
)

// A screenshot tool answers with a picture inside its tool_result; Kiro takes
// tool results as text, so the picture must still reach the model as one of the
// message's images.
func TestKiroTranslateKeepsAToolResultsPicture(t *testing.T) {
	body := `{"model":"claude-opus-4-5","max_tokens":100,
		"tools":[{"name":"screenshot","description":"Take a screenshot","input_schema":{"type":"object","properties":{}}}],
		"messages":[
		{"role":"user","content":"What is on the screen?"},
		{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"screenshot","input":{}}]},
		{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[
			{"type":"text","text":"Screen 1024x768"},
			{"type":"image","source":{"type":"base64","media_type":"image/png","data":"UE5H"}}]}]}]}`
	var req antigravity.ClaudeRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	messages, system, tools := translateClaudeRequest(&req)
	payload, _ := kiro.BuildKiroPayload(messages, system, "claude-opus-4-5", tools, "conv-1", "")
	cs, _ := payload["conversationState"].(map[string]any)
	current, _ := cs["currentMessage"].(map[string]any)
	uim, _ := current["userInputMessage"].(map[string]any)
	images, _ := uim["images"].([]map[string]any)
	if len(images) != 1 {
		t.Fatalf("images = %#v, want the tool result's picture", uim["images"])
	}
	source, _ := images[0]["source"].(map[string]any)
	if images[0]["format"] != "png" || source["bytes"] != "UE5H" {
		t.Errorf("image = %#v", images[0])
	}
	ctx, _ := uim["userInputMessageContext"].(map[string]any)
	results, _ := ctx["toolResults"].([]map[string]any)
	if len(results) != 1 || results[0]["toolUseId"] != "toolu_1" {
		t.Fatalf("toolResults = %#v", ctx["toolResults"])
	}
	content, _ := results[0]["content"].([]map[string]any)
	if len(content) != 1 || content[0]["text"] != "Screen 1024x768" {
		t.Errorf("tool result text = %#v", results[0]["content"])
	}
}
