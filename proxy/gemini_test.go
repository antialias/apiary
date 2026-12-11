package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestGeminiSchemaSanitizer(t *testing.T) {
	raw := json.RawMessage(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"$defs": {
			"Filter": {
				"type": "object",
				"additionalProperties": false,
				"properties": {
					"pattern": {"type": "string", "format": "uri"},
					"limit": {"anyOf": [{"type": "integer", "minimum": 1}, {"type": "null"}]}
				}
			}
		},
		"type": "object",
		"additionalProperties": false,
		"properties": {
			"path": {"type": ["string", "null"], "description": "target path"},
			"filter": {"$ref": "#/$defs/Filter"},
			"mode": {"const": "fast"}
		},
		"required": ["path", "missing_prop"]
	}`)
	clean := sanitizeGeminiSchema(raw)
	if clean == nil {
		t.Fatal("nil sanitized schema")
	}
	for _, banned := range []string{"$schema", "$defs", "additionalProperties"} {
		if _, has := clean[banned]; has {
			t.Fatalf("sanitized schema still has %q: %+v", banned, clean)
		}
	}
	props := clean["properties"].(map[string]any)
	pathProp := props["path"].(map[string]any)
	if pathProp["type"] != "string" || pathProp["nullable"] != true {
		t.Fatalf("path prop = %+v, want type=string nullable=true", pathProp)
	}
	filterProp := props["filter"].(map[string]any)
	fprops := filterProp["properties"].(map[string]any)
	if _, has := fprops["pattern"].(map[string]any)["format"]; has {
		t.Fatalf("unsupported format uri leaked: %+v", fprops["pattern"])
	}
	limProp := fprops["limit"].(map[string]any)
	if limProp["type"] != "integer" || limProp["nullable"] != true {
		t.Fatalf("optional limit prop = %+v, want type=integer nullable=true", limProp)
	}
	modeProp := props["mode"].(map[string]any)
	if modeProp["type"] != "string" || len(modeProp["enum"].([]string)) != 1 || modeProp["enum"].([]string)[0] != "fast" {
		t.Fatalf("const mode prop = %+v", modeProp)
	}
	req := clean["required"].([]string)
	if len(req) != 1 || req[0] != "path" {
		t.Fatalf("required = %v, want [path] (missing_prop pruned)", req)
	}

	// Array without items gets a default items schema; tuple items uses first element;
	// parameterless object returns nil so parameters is omitted; integer enum is dropped.
	edge := sanitizeGeminiSchema(json.RawMessage(`{
		"type": "object",
		"properties": {
			"batch": {"type": "array"},
			"pair": {"type": "array", "items": [{"type": "string"}, {"type": "integer"}]},
			"level": {"type": "integer", "enum": [1, 2, 3]},
			"meta": {"type": "object", "properties": {}}
		}
	}`))
	eprops := edge["properties"].(map[string]any)
	batchItems := eprops["batch"].(map[string]any)["items"].(map[string]any)
	if batchItems["type"] != "object" {
		t.Fatalf("batch.items = %+v, want {type:object}", batchItems)
	}
	pairItems := eprops["pair"].(map[string]any)["items"].(map[string]any)
	if pairItems["type"] != "string" {
		t.Fatalf("pair.items = %+v, want {type:string}", pairItems)
	}
	if _, hasEnum := eprops["level"].(map[string]any)["enum"]; hasEnum {
		t.Fatalf("integer enum should be stripped: %+v", eprops["level"])
	}
	if _, hasEmptyProps := eprops["meta"].(map[string]any)["properties"]; hasEmptyProps {
		t.Fatalf("empty nested properties should be omitted: %+v", eprops["meta"])
	}
	if got := sanitizeGeminiSchema(json.RawMessage(`{"type":"object","properties":{}}`)); got != nil {
		t.Fatalf("empty root object should return nil, got %+v", got)
	}
}

func TestGeminiThinkingLevelMapping(t *testing.T) {
	cases := []struct {
		model    string
		effort   string
		thinking string
		want     string
	}{
		{"gemini-4-neon", "xhigh", "", "XHIGH"},
		{"gemini-4-hydrogen", "max", "", "XHIGH"},
		{"gemini-4-carbon", "xhigh", "", "HIGH"},
		{"gemini-4-carbon", "minimal", "", "LOW"},
		{"gemini-4-neon", "medium", "", "MEDIUM"},
		{"gemini-4-neon", "", "", "LOW"},
		{"gemini-4-neon", "", `{"type":"disabled"}`, "LOW"},
		{"gemini-4-neon", "", `{"type":"adaptive"}`, ""},
		{"gemini-4-neon", "", `{"type":"enabled","budget_tokens":4096}`, "MEDIUM"},
	}
	for _, tc := range cases {
		body := `{"model":"` + tc.model + `","messages":[{"role":"user","content":"hi"}]`
		if tc.effort != "" {
			body += `,"output_config":{"effort":"` + tc.effort + `"}`
		}
		if tc.thinking != "" {
			body += `,"thinking":` + tc.thinking
		}
		body += `}`
		enc, _, _, err := translateAnthropicToGemini([]byte(body))
		if err != nil {
			t.Fatalf("%s/%s/%s: %v", tc.model, tc.effort, tc.thinking, err)
		}
		var out struct {
			GenerationConfig struct {
				ThinkingConfig struct {
					IncludeThoughts bool   `json:"includeThoughts"`
					ThinkingLevel   string `json:"thinkingLevel"`
				} `json:"thinkingConfig"`
			} `json:"generationConfig"`
		}
		if err := json.Unmarshal(enc, &out); err != nil {
			t.Fatal(err)
		}
		if !out.GenerationConfig.ThinkingConfig.IncludeThoughts {
			t.Fatalf("%s/%s/%s: includeThoughts false", tc.model, tc.effort, tc.thinking)
		}
		if out.GenerationConfig.ThinkingConfig.ThinkingLevel != tc.want {
			t.Fatalf("%s/%s/%s: thinkingLevel = %q, want %q", tc.model, tc.effort, tc.thinking, out.GenerationConfig.ThinkingConfig.ThinkingLevel, tc.want)
		}
	}
}

func TestGeminiStructuredToolChoiceNonStreaming(t *testing.T) {
	// Non-streaming structured-output caller (e.g. max_tokens: 1500, no thinking
	// or effort, forced tool_choice {"type":"tool","name":"answer"}, and
	// additionalProperties: false in the tool schema).
	reqBody := `{
		"model": "gemini-4-neon",
		"max_tokens": 1500,
		"stream": false,
		"tools": [{
			"name": "answer",
			"description": "Emit structured answer",
			"input_schema": {
				"type": "object",
				"additionalProperties": false,
				"properties": {
					"summary": {"type": "string"},
					"confidence": {"type": "number"}
				},
				"required": ["summary"]
			}
		}],
		"tool_choice": {"type": "tool", "name": "answer"},
		"messages": [{"role": "user", "content": "What is the status?"}]
	}`
	enc, stream, model, err := translateAnthropicToGemini([]byte(reqBody))
	if err != nil {
		t.Fatalf("translateAnthropicToGemini: %v", err)
	}
	if stream {
		t.Fatal("expected stream=false")
	}
	if model != "gemini-4-neon" {
		t.Fatalf("model = %q", model)
	}
	var gemReq map[string]any
	if err := json.Unmarshal(enc, &gemReq); err != nil {
		t.Fatal(err)
	}
	genCfg := gemReq["generationConfig"].(map[string]any)
	if _, hasMax := genCfg["maxOutputTokens"]; hasMax {
		t.Fatalf("maxOutputTokens should be omitted so always-on thinking cannot starve small max_tokens callers: %+v", genCfg)
	}
	thinkCfg := genCfg["thinkingConfig"].(map[string]any)
	if thinkCfg["thinkingLevel"] != "LOW" {
		t.Fatalf("thinkingLevel = %v, want LOW when neither thinking nor effort is set", thinkCfg["thinkingLevel"])
	}
	toolCfg := gemReq["toolConfig"].(map[string]any)["functionCallingConfig"].(map[string]any)
	if toolCfg["mode"] != "ANY" {
		t.Fatalf("functionCallingConfig.mode = %v, want ANY", toolCfg["mode"])
	}
	allowed := toolCfg["allowedFunctionNames"].([]any)
	if len(allowed) != 1 || allowed[0] != "answer" {
		t.Fatalf("allowedFunctionNames = %v, want [answer]", allowed)
	}
	decls := gemReq["tools"].([]any)[0].(map[string]any)["functionDeclarations"].([]any)
	params := decls[0].(map[string]any)["parameters"].(map[string]any)
	if _, hasAP := params["additionalProperties"]; hasAP {
		t.Fatalf("additionalProperties leaked into Gemini tool parameters: %+v", params)
	}

	// Verify tool_choice auto/none/any too.
	for _, tc := range []struct{ raw, want string }{
		{`{"type":"auto"}`, "AUTO"},
		{`{"type":"none"}`, "NONE"},
		{`{"type":"any"}`, "ANY"},
	} {
		got := translateGeminiToolChoice(json.RawMessage(tc.raw))
		mode := got["functionCallingConfig"].(map[string]any)["mode"]
		if mode != tc.want {
			t.Fatalf("tool_choice %s -> mode %v, want %s", tc.raw, mode, tc.want)
		}
	}

	// Mock upstream Gemini SSE response returning thought + forced answer tool call,
	// translated back to a non-streaming Anthropic JSON message.
	sse := "data: {\"responseId\":\"r_ask\",\"modelVersion\":\"gemini-4-neon\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"thought\":true,\"text\":\"brief check\",\"thoughtSignature\":\"SIG_T\"}]}}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"functionCall\":{\"id\":\"fc_ans\",\"name\":\"answer\",\"args\":{\"summary\":\"all clear\",\"confidence\":0.95}},\"thoughtSignature\":\"SIG_F\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":200,\"candidatesTokenCount\":30,\"thoughtsTokenCount\":80,\"totalTokenCount\":310}}\n\n"
	upResp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sse)),
	}
	outResp := translateGeminiResponse(upResp, false, "gemini-4-neon", "google/gemini-4-neon", 1.0, nil, nil, nil, nil, nil)
	if outResp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", outResp.StatusCode)
	}
	if ct := outResp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	bodyBytes, err := io.ReadAll(outResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var msg struct {
		Type       string `json:"type"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type  string         `json:"type"`
			Name  string         `json:"name"`
			Input map[string]any `json:"input"`
		} `json:"content"`
	}
	if err := json.Unmarshal(bodyBytes, &msg); err != nil {
		t.Fatalf("unmarshal Anthropic JSON: %v\nbody=%s", err, bodyBytes)
	}
	if msg.Type != "message" || msg.StopReason != "tool_use" {
		t.Fatalf("type=%q stop_reason=%q, want message/tool_use\nbody=%s", msg.Type, msg.StopReason, bodyBytes)
	}
	var found bool
	for _, blk := range msg.Content {
		if blk.Type == "tool_use" && blk.Name == "answer" && blk.Input["summary"] == "all clear" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected tool_use block for answer in response:\n%s", bodyBytes)
	}
}

func TestGeminiTextSignatureNotTrailingRedacted(t *testing.T) {
	// A final text part carrying a Gemini thoughtSignature must NOT emit a
	// trailing redacted_thinking block after text (which makes Claude Code -p
	// print empty stdout).
	sse := "data: {\"responseId\":\"r_txt\",\"modelVersion\":\"gemini-4-neon\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"OK-GEMINI\",\"thoughtSignature\":\"SIG_TEXT_FINAL\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":50,\"candidatesTokenCount\":5,\"thoughtsTokenCount\":10,\"totalTokenCount\":65}}\n\n"

	var buf bytes.Buffer
	if err := translateGeminiSSE(strings.NewReader(sse), &buf, "gemini-4-neon", 1.0, nil, nil, nil, nil, nil); err != nil {
		t.Fatalf("translateGeminiSSE: %v", err)
	}
	if strings.Contains(buf.String(), `"type":"redacted_thinking"`) {
		t.Fatalf("unexpected trailing redacted_thinking in text SSE:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), `"OK-GEMINI"`) {
		t.Fatalf("missing text in SSE:\n%s", buf.String())
	}

	st, agg := aggregateGeminiSSE(strings.NewReader(sse), "gemini-4-neon", 1.0, nil, nil, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("status = %d", st)
	}
	var msg struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(agg, &msg); err != nil {
		t.Fatal(err)
	}
	if len(msg.Content) != 1 || msg.Content[0].Type != "text" || msg.Content[0].Text != "OK-GEMINI" {
		t.Fatalf("content = %+v, want single text block", msg.Content)
	}
}

func TestGeminiThreadContinueLocalReject(t *testing.T) {
	contBody := []byte(`{"model":"gemini-4-neon","thread":{"type":"continue","previous_message_id":"msg_gem_1"},"messages":[{"role":"user","content":"follow up"}]}`)
	if !isAnthropicThreadContinue(contBody) {
		t.Fatal("expected isAnthropicThreadContinue=true")
	}
	createBody := []byte(`{"model":"gemini-4-neon","thread":{"type":"create"},"messages":[{"role":"user","content":"hi"}]}`)
	if isAnthropicThreadContinue(createBody) {
		t.Fatal("expected isAnthropicThreadContinue=false for create")
	}
	w := googleWire{key: func(_ *tenant, _ context.Context, _ string) (string, error) { return "k-test", nil }}
	tn := newTenant(tenantRow{Tenant: "ten_test"})
	tn.pref.mu.Lock()
	tn.pref.accounts = map[string]acctStanding{"g-one": {Provider: "google", Kind: "api"}}
	tn.pref.mu.Unlock()
	info := reqInfo{tenant: tn, poolAccount: "g-one"}
	if msg := w.prepare(&info, contBody, "/v1/messages"); msg != "" {
		t.Fatalf("prepare refused continue (would failover instead of 400): %s", msg)
	}
	resp := w.localReject(info)
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("localReject = %+v, want 400", resp)
	}
	translated := w.translateError(resp, info)
	if translated.StatusCode != http.StatusBadRequest {
		t.Fatalf("translated status = %d, want 400", translated.StatusCode)
	}
	b, _ := io.ReadAll(translated.Body)
	if !strings.Contains(string(b), "invalid_request_error") || !strings.Contains(string(b), "message-threads continue") {
		t.Fatalf("unexpected translated 400 body: %s", b)
	}
}

func TestGeminiSystemStripsBillingHeaderForCache(t *testing.T) {
	body := []byte(`{
		"model": "gemini-4-neon",
		"system": [
			{"type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.345; cc_entrypoint=cli; cch=ab12f;"},
			{"type": "text", "text": "You are a helpful coding assistant."}
		],
		"messages": [{"role": "user", "content": "hi"}]
	}`)
	enc, _, _, err := translateAnthropicToGemini(body)
	if err != nil {
		t.Fatalf("translateAnthropicToGemini: %v", err)
	}
	var out struct {
		SystemInstruction struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"systemInstruction"`
	}
	if err := json.Unmarshal(enc, &out); err != nil {
		t.Fatal(err)
	}
	if len(out.SystemInstruction.Parts) != 1 || out.SystemInstruction.Parts[0].Text != "You are a helpful coding assistant." {
		t.Fatalf("systemInstruction = %+v, want billing header stripped", out.SystemInstruction)
	}
}

func TestGeminiThoughtSignatureRoundTripAndStrip(t *testing.T) {
	// 1. Gemini SSE returns thought+sig, functionCall+sig, then text.
	sse := "data: {\"responseId\":\"r1\",\"modelVersion\":\"gemini-4-neon\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"thought\":true,\"text\":\"checking files\",\"thoughtSignature\":\"SIG_THOUGHT_1\"}]}}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"functionCall\":{\"id\":\"fc_1\",\"name\":\"read_file\",\"args\":{\"path\":\"a.go\"}},\"thoughtSignature\":\"SIG_FC_1\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"cachedContentTokenCount\":400,\"candidatesTokenCount\":50,\"thoughtsTokenCount\":200,\"totalTokenCount\":1250}}\n\n"

	var buf bytes.Buffer
	mark := newScaleMark("google/gemini-4-neon", 0.5)
	if err := translateGeminiSSE(strings.NewReader(sse), &buf, "gemini-4-neon", 0.5, mark, nil, nil, nil, nil); err != nil {
		t.Fatalf("translateGeminiSSE: %v", err)
	}
	outSSE := buf.String()
	if !strings.Contains(outSSE, `"type":"thinking"`) || !strings.Contains(outSSE, `"signature":"apg1:`) {
		t.Fatalf("expected apg1: thinking block in SSE:\n%s", outSSE)
	}
	if !strings.Contains(outSSE, `"type":"redacted_thinking"`) || !strings.Contains(outSSE, `"type":"tool_use"`) {
		t.Fatalf("expected redacted_thinking carrier + tool_use in SSE:\n%s", outSSE)
	}
	if !strings.Contains(outSSE, `"stop_reason":"tool_use"`) {
		t.Fatalf("expected stop_reason=tool_use:\n%s", outSSE)
	}
	// Check scaled input (uncached 600 / 0.5 = 1200, cached 400 / 0.5 = 800, visible out = 50).
	if !strings.Contains(outSSE, `"input_tokens":1200`) || !strings.Contains(outSSE, `"cache_read_input_tokens":800`) || !strings.Contains(outSSE, `"output_tokens":50`) {
		t.Fatalf("unexpected usage in SSE:\n%s", outSSE)
	}

	// 2. Also aggregate non-streaming and feed the assistant blocks back into Gemini.
	status, aggBytes := aggregateGeminiSSE(strings.NewReader(sse), "gemini-4-neon", 1.0, nil, nil, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("aggregate status %d: %s", status, aggBytes)
	}
	var agg struct {
		Content []json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(aggBytes, &agg); err != nil {
		t.Fatal(err)
	}

	// Build turn 2: assistant reply from Gemini + tool_result + an older Claude turn with foreign thinking & tool_use.
	nextReq, _ := json.Marshal(map[string]any{
		"model": "gemini-4-neon",
		"messages": []any{
			map[string]any{"role": "user", "content": "read a.go"},
			map[string]any{"role": "assistant", "content": []any{
				map[string]any{"type": "thinking", "thinking": "claude thought", "signature": "anth_real_sig"},
				map[string]any{"type": "tool_use", "id": "toolu_claude_1", "name": "ls", "input": map[string]any{}},
			}},
			map[string]any{"role": "user", "content": []any{
				map[string]any{"type": "tool_result", "tool_use_id": "toolu_claude_1", "content": "a.go"},
			}},
			map[string]any{"role": "assistant", "content": agg.Content},
			map[string]any{"role": "user", "content": []any{
				map[string]any{"type": "tool_result", "tool_use_id": "fc_1", "content": "package main"},
			}},
		},
	})

	// 2a. Anthropic -> Gemini restores SIG_THOUGHT_1 and SIG_FC_1, and puts skip_thought_signature_validator on Claude's historical tool_use.
	gemReq, _, _, err := translateAnthropicToGemini(nextReq)
	if err != nil {
		t.Fatalf("turn 2 translateAnthropicToGemini: %v", err)
	}
	gs := string(gemReq)
	if !strings.Contains(gs, `"thoughtSignature":"SIG_THOUGHT_1"`) || !strings.Contains(gs, `"thoughtSignature":"SIG_FC_1"`) {
		t.Fatalf("expected unpacked Gemini signatures in turn 2:\n%s", gs)
	}
	if !strings.Contains(gs, `"thoughtSignature":"skip_thought_signature_validator"`) {
		t.Fatalf("expected skip_thought_signature_validator on historical Claude tool call:\n%s", gs)
	}
	if strings.Contains(gs, "anth_real_sig") || strings.Contains(gs, "apg1:") {
		t.Fatalf("Anthropic or raw apg1: signature leaked into Gemini request:\n%s", gs)
	}

	// 2b. Cross-provider strip removes apg1: blocks while keeping Anthropic's own thinking block intact.
	stripped := stripGeminiThinkingBlocks(nextReq)
	ss := string(stripped)
	if strings.Contains(ss, "apg1:") {
		t.Fatalf("apg1: carrier survived stripGeminiThinkingBlocks:\n%s", ss)
	}
	if !strings.Contains(ss, "anth_real_sig") {
		t.Fatalf("real Anthropic thinking signature was stripped:\n%s", ss)
	}
	// Fast-path returns identical slice when no apg1: is present.
	plain := []byte(`{"model":"claude-opus-5-5","messages":[{"role":"user","content":"hi"}]}`)
	if &stripGeminiThinkingBlocks(plain)[0] != &plain[0] {
		t.Fatal("fast-path should not reallocate when no apg1: is present")
	}
}

func TestGeminiChatChargeAndServedTokens(t *testing.T) {
	u := &geminiUsageMeta{
		PromptTokenCount:        1_000_000,
		CachedContentTokenCount: 800_000,
		CandidatesTokenCount:    100_000,
		ThoughtsTokenCount:      200_000,
	}
	// gemini-4-neon: 200k uncached * $3 + 800k cached * $0.15 + 300k billed out * $15 = $0.60 + $0.12 + $4.50 = $5.22
	charge, basis, usageMap := geminiChatCharge("gemini-4-neon", u)
	if basis != "derived" {
		t.Fatalf("basis = %q, want derived", basis)
	}
	if diff := charge - 5.22; diff < -1e-6 || diff > 1e-6 {
		t.Fatalf("charge = %.6f, want 5.22", charge)
	}
	if usageMap["input_tokens"] != 200_000 || usageMap["cached_tokens"] != 800_000 ||
		usageMap["output_tokens"] != 100_000 || usageMap["thinking_tokens"] != 200_000 {
		t.Fatalf("usageMap = %+v", usageMap)
	}
	// Unknown model falls back to highest (carbon: $4/$0.20/$20) with upper_bound.
	ucharge, ubasis, _ := geminiChatCharge("gemini-4-future", u)
	if ubasis != "upper_bound" || ucharge <= charge {
		t.Fatalf("unknown model charge = %.4f (%s)", ucharge, ubasis)
	}
	// servedCap.noteGemini reports raw output including thinking via rawOutput().
	sc := &servedCap{}
	sc.noteGemini("gemini-4-neon", u)
	if got := sc.rawOutput(); got == nil || *got != 300_000 {
		t.Fatalf("rawOutput = %v, want 300000", got)
	}
}

func TestGeminiRefusalAndErrorTranslation(t *testing.T) {
	// Direct HTTP refusals (no tripShapeHeader) classify properly.
	makeResp := func(status int, body string) *http.Response {
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}
	}
	// 402 -> unpaid on balance
	r402 := googleRefusal(makeResp(402, `{"error":{"code":402,"message":"Prepay balance empty"}}`), "gemini-4-neon")
	if r402.class != refUnpaid || len(r402.limits) != 1 || r402.limits[0].name != googlePot {
		t.Fatalf("402 refusal = %+v", r402)
	}
	// PerDay 429 without RetryDelay -> spent with midnight Pacific reset
	rDay := googleRefusal(makeResp(429, `{"error":{"code":429,"message":"quota exceeded","details":[{"@type":"type.googleapis.com/google.rpc.QuotaFailure","violations":[{"quotaId":"GenerateRequestsPerDayPerProjectPerModel"}]}]}}`), "gemini-4-neon")
	if rDay.class != refSpent || len(rDay.limits) != 1 || rDay.limits[0].resets.IsZero() {
		t.Fatalf("daily 429 refusal = %+v", rDay)
	}
	// Burst 429 -> throttled
	rBurst := googleRefusal(makeResp(429, `{"error":{"code":429,"message":"rate limit","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"12s"}]}}`), "gemini-4-neon")
	if rBurst.class != refThrottled {
		t.Fatalf("burst 429 refusal = %+v", rBurst)
	}
	// Over-window 400 -> rewritten to Anthropic "prompt is too long"
	w := googleWire{}
	over := w.translateError(makeResp(400, `{"error":{"code":400,"message":"The input token count (1200000) exceeds the maximum number of tokens allowed (1048576)."}}`), reqInfo{})
	b, _ := io.ReadAll(over.Body)
	if over.StatusCode != 400 || !strings.Contains(string(b), "prompt is too long:") {
		t.Fatalf("over-window translated = %d %s", over.StatusCode, b)
	}
}

func TestGeminiChatClassE2E(t *testing.T) {
	// Mock Gemini upstream: key1 returns 402 (prepay empty), key2 succeeds with SSE.
	var seenKeys []string
	var seenPath, seenQuery string
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k := r.Header.Get("X-Goog-Api-Key")
		seenKeys = append(seenKeys, k)
		seenPath = r.URL.Path
		seenQuery = r.URL.RawQuery
		if k == "AIza-empty" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = w.Write([]byte(`{"error":{"code":402,"message":"Prepay balance is $0"}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"responseId\":\"e2e1\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"thought\":true,\"text\":\"plan\",\"thoughtSignature\":\"SIG1\"},{\"text\":\"hello from gemini\"}]}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":500,\"cachedContentTokenCount\":100,\"candidatesTokenCount\":20,\"thoughtsTokenCount\":30,\"totalTokenCount\":550}}\n\n")
	}))
	defer gemSrv.Close()

	// Build standalone tenant + mock brain with two Google accounts (g-one -> 402, g-two -> 200).
	unit := googleUnit
	brainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/api-key"):
			acct := r.URL.Query().Get("account")
			keys := map[string]string{"g-one": "AIza-empty", "g-two": "AIza-good"}
			if k, ok := keys[acct]; ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"account": acct, "api_key": k})
				return
			}
			http.NotFound(w, r)
		case strings.HasSuffix(r.URL.Path, "/reports"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"results":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer brainSrv.Close()

	oldGoogle := googleUpstream
	googleUpstream = gemSrv.URL
	oldBrain := brainBase
	brainBase = brainSrv.URL
	t.Cleanup(func() { googleUpstream, brainBase = oldGoogle, oldBrain })

	gemTarget, _ := url.Parse(gemSrv.URL)
	anthTarget, _ := url.Parse("https://api.anthropic.com")
	now := time.Now()
	makeStanding := func() acctStanding {
		st := acctStanding{Provider: "google", Kind: "api", AsOf: epoch(now.Add(-time.Minute))}
		st.Allowance.Windows = map[string]checkWindow{}
		st.Money = map[string]moneyPot{googlePot: {Unit: &unit, Limits: map[string]potLimit{}}}
		return st
	}
	const routeID = "gemini/google/gemini-4-neon"
	m := classMemberPref{
		ID: "google/gemini-4-neon", Priority: 1, Kind: "provider",
		Provider: "google", Model: "gemini-4-neon", Route: routeID,
		ContextWindow: 1048576, AnthropicTokenRatio: 0.91,
	}
	route := memberRoute(routeID, "chat", m.ID, "", "google", "g-one", "g-two")
	route.Pay, route.Scope = []string{"g-one/balance", "g-two/balance"}, "gemini-4-neon"
	seedQuota(t, map[string]acctStanding{"g-one": makeStanding(), "g-two": makeStanding()},
		map[string]routePref{routeID: route},
		map[string]potSettings{"g-one/balance": {Topup: "off"}, "g-two/balance": {Topup: "off"}},
		[]string{"g-one/balance", "g-two/balance"})
	start, end := budgetPeriod(unixSeconds(now))
	l := &checkLedger{
		AsOf:       epoch(now),
		Pots:       map[string]ledgerPot{"g-one/balance": {Unit: &unit}, "g-two/balance": {Unit: &unit}},
		Rates:      map[string]ledgerRates{},
		RateTables: map[string][]string{googleUnit: {}},
	}
	l.Period.Start, l.Period.End = start, end
	lan.pref.mu.Lock()
	lan.pref.ledger = l
	lan.pref.classes = map[string]classPref{
		"gemini": {Display: "Gemini", Members: []classMemberPref{m}},
	}
	lan.pref.mu.Unlock()
	t.Cleanup(func() {
		lan.ledgerMu.Lock()
		lan.ledgerOwn, lan.ledgerLastErr = nil, ""
		lan.ledgerMu.Unlock()
		lan.apiKeyMu.Lock()
		lan.apiKeys = map[string]apiKeyEntry{}
		lan.apiKeyStates = map[string]string{}
		lan.apiKeyFails = map[string]apiKeyFail{}
		lan.apiKeyMu.Unlock()
	})

	p := &provider{name: "google", target: gemTarget, wire: newGoogleWire(gemTarget)}
	oldProviders := providers
	providers = []*provider{p}
	t.Cleanup(func() { providers = oldProviders })

	// Drive prepare + apply + HTTP round-trip + translate through failoverTransport.
	origBody := []byte(`{"model":"claude-gemini","stream":true,"messages":[{"role":"user","content":"say hi"}]}`)
	q := classReq{origBody: origBody, inPath: "/v1/messages"}
	info, _, _, ok := lan.actuateClassMember("gemini", m, stateRouted, q, false, map[string]string{})
	if !ok {
		t.Fatal("actuateClassMember failed")
	}
	if info.poolAccount != "g-one" {
		t.Fatalf("first account = %q, want g-one", info.poolAccount)
	}
	info.classCtx = &classRoute{
		classReq: q, tenant: lan, class: "gemini", session: "s1",
		member: m, members: []classMemberPref{m},
		origHeader: http.Header{},
		served:     newServedHop("gemini", m, info, info.eff, ""),
		scale:      newScaleMark(memberScaleKey(m), info.ratio),
	}
	info.scale = info.classCtx.scale

	ft := &failoverTransport{base: http.DefaultTransport, anthropic: anthTarget}
	req, _ := http.NewRequest(http.MethodPost, gemSrv.URL+"/v1/messages", bytes.NewReader(info.body))
	p.wire.apply(req, info)
	req = req.WithContext(withTenant(req.Context(), lan))
	req = req.WithContext(context.WithValue(req.Context(), infoKey, info))

	resp, err := ft.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d (keys=%v): %s", resp.StatusCode, seenKeys, body)
	}
	if len(seenKeys) != 2 || seenKeys[0] != "AIza-empty" || seenKeys[1] != "AIza-good" {
		t.Fatalf("seenKeys = %v, want [AIza-empty AIza-good] (402 failover)", seenKeys)
	}
	if seenPath != "/v1beta/models/gemini-4-neon:streamGenerateContent" || seenQuery != "alt=sse" {
		t.Fatalf("upstream URL = %s?%s", seenPath, seenQuery)
	}
	if !strings.Contains(string(body), "hello from gemini") || !strings.Contains(string(body), "apg1:") {
		t.Fatalf("unexpected Anthropic SSE reply:\n%s", body)
	}
	// Verify a USD ledger entry was recorded for g-two/balance.
	lan.ledgerMu.Lock()
	nEntries := len(lan.ledgerOwn)
	var gotEntry ledgerEntry
	if nEntries > 0 {
		gotEntry = lan.ledgerOwn[0].e
	}
	lan.ledgerMu.Unlock()
	if nEntries != 1 || gotEntry.Account != "g-two" || gotEntry.Pot != googlePot || gotEntry.Unit != googleUnit || gotEntry.Charge == nil || *gotEntry.Charge <= 0 {
		t.Fatalf("ledger entries = %d, first = %+v", nEntries, gotEntry)
	}
	// Verify g-one's balance pot is now recorded unpaid so the next dial skips straight to g-two.
	nextAcct, _, nextOK := lan.providerMemberDial(m, "", false, false, nowFn())
	if !nextOK || nextAcct != "g-two" {
		t.Fatalf("next providerMemberDial = (%q, %v), want (g-two, true) after g-one 402 unpaid", nextAcct, nextOK)
	}
}
