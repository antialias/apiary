package main

// ---- Google Gemini 4 chat translator (shared) ----
//
// Translates Anthropic /v1/messages <-> Gemini Developer API stateless
// POST /v1beta/models/<model>:streamGenerateContent?alt=sse.
//
// Key design points (docs/quota-model/12-provider-google.md):
//   - Stateless thought-signature carry-and-strip: Gemini's thought parts and
//     encrypted thoughtSignatures are carried back to Claude Code inside
//     Anthropic thinking / redacted_thinking blocks tagged with geminiSigPrefix
//     ("apg1:"), unpacked on subsequent Gemini turns, and stripped by
//     stripGeminiThinkingBlocks before any request reaches Anthropic or another
//     provider. Historical non-Gemini function calls without a Gemini signature
//     get Google's documented fallback "skip_thought_signature_validator".
//   - Usage & ledger: Gemini's promptTokenCount is the TOTAL prompt (including
//     cachedContentTokenCount); candidatesTokenCount excludes thoughtsTokenCount,
//     which is billed at the output rate. Client-facing usage reports disjoint
//     uncached input, cache_read (scaled by ratio) and transcript-visible output;
//     served events and the USD ledger record raw uncached input, cached read
//     and billed output (candidates + thoughts).

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// geminiSigPrefix tags Anthropic thinking.signature and
	// redacted_thinking.data values that carry a Gemini thoughtSignature.
	geminiSigPrefix = "apg1:"
	// geminiSkipThoughtSig is Google's documented dummy thoughtSignature for
	// historical tool calls originating from a non-Gemini model.
	geminiSkipThoughtSig = "skip_thought_signature_validator"
)

// geminiChatRate is a Gemini chat model's published Paid Tier USD prices per
// 1M tokens (input, implicit cache read, output including thinking).
type geminiChatRate struct {
	Input  float64
	Cached float64
	Output float64
}

// Published Paid Tier rates as of 2026-12-11 (docs/quota-model/12-provider-google.md).
var geminiChatRates = map[string]geminiChatRate{
	"gemini-4-hydrogen": {Input: 1.50, Cached: 0.075, Output: 7.50},
	"gemini-4-neon":     {Input: 3.00, Cached: 0.15, Output: 15.00},
	"gemini-4-carbon":   {Input: 4.00, Cached: 0.20, Output: 20.00},
}

// geminiChatCharge computes the exact USD charge for one Gemini chat response
// from usageMetadata. Unknown models charge at the highest rate in the table
// with basis "upper_bound" so a budget never undercounts.
func geminiChatCharge(model string, u *geminiUsageMeta) (charge float64, basis string, usage map[string]int) {
	basis = "derived"
	rate, ok := geminiChatRates[model]
	if !ok {
		basis = "upper_bound"
		for _, r := range geminiChatRates {
			rate.Input = max(rate.Input, r.Input)
			rate.Cached = max(rate.Cached, r.Cached)
			rate.Output = max(rate.Output, r.Output)
		}
	}
	totalIn := max(u.PromptTokenCount+u.ToolUsePromptTokenCount, 0)
	cached := min(max(u.CachedContentTokenCount, 0), totalIn)
	uncached := totalIn - cached
	outBilled := max(u.CandidatesTokenCount, 0) + max(u.ThoughtsTokenCount, 0)
	charge = (float64(uncached)*rate.Input + float64(cached)*rate.Cached + float64(outBilled)*rate.Output) / googleTokensPerRate
	usage = map[string]int{
		"input_tokens":    uncached,
		"cached_tokens":   cached,
		"output_tokens":   max(u.CandidatesTokenCount, 0),
		"thinking_tokens": max(u.ThoughtsTokenCount, 0),
	}
	return charge, basis, usage
}

// ---- stateless apg1: thought-signature carrier ----

type geminiSigCarrier struct {
	Kind string `json:"k"`           // "t" = thought part, "f" = functionCall signature, "p" = text/part signature
	Sig  string `json:"s"`           // opaque Gemini thoughtSignature
	Call string `json:"c,omitempty"` // tool_use.id when k == "f"
}

func encodeGeminiSig(c geminiSigCarrier) string {
	b, _ := json.Marshal(c)
	return geminiSigPrefix + base64.RawURLEncoding.EncodeToString(b)
}

func decodeGeminiSig(s string) (geminiSigCarrier, bool) {
	if !strings.HasPrefix(s, geminiSigPrefix) {
		return geminiSigCarrier{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, geminiSigPrefix))
	if err != nil {
		return geminiSigCarrier{}, false
	}
	var c geminiSigCarrier
	if json.Unmarshal(raw, &c) != nil || c.Sig == "" {
		return geminiSigCarrier{}, false
	}
	return c, true
}

// stripGeminiThinkingBlocks removes all apg1:-tagged thinking and
// redacted_thinking blocks from an Anthropic request body before it is sent to
// Anthropic or any non-Gemini provider. Fast-paths with zero allocations when
// the body carries no apg1: tag.
func stripGeminiThinkingBlocks(body []byte) []byte {
	if len(body) == 0 || !bytes.Contains(body, []byte(geminiSigPrefix)) {
		return body
	}
	var req map[string]json.RawMessage
	if json.Unmarshal(body, &req) != nil {
		return body
	}
	rawMsgs, ok := req["messages"]
	if !ok || len(rawMsgs) == 0 {
		return body
	}
	var msgs []map[string]json.RawMessage
	if json.Unmarshal(rawMsgs, &msgs) != nil {
		return body
	}
	changed := false
	for i, m := range msgs {
		rawContent, ok := m["content"]
		if !ok || !bytes.Contains(rawContent, []byte(geminiSigPrefix)) {
			continue
		}
		var blocks []json.RawMessage
		if json.Unmarshal(rawContent, &blocks) != nil {
			continue
		}
		kept := make([]json.RawMessage, 0, len(blocks))
		dropped := false
		for _, blk := range blocks {
			var probe struct {
				Type      string `json:"type"`
				Signature string `json:"signature"`
				Data      string `json:"data"`
			}
			if json.Unmarshal(blk, &probe) == nil {
				if (probe.Type == "thinking" && strings.HasPrefix(probe.Signature, geminiSigPrefix)) ||
					(probe.Type == "redacted_thinking" && strings.HasPrefix(probe.Data, geminiSigPrefix)) {
					dropped = true
					continue
				}
			}
			kept = append(kept, blk)
		}
		if !dropped {
			continue
		}
		changed = true
		if len(kept) == 0 {
			kept = []json.RawMessage{json.RawMessage(`{"type":"text","text":""}`)}
		}
		enc, err := json.Marshal(kept)
		if err != nil {
			return body
		}
		msgs[i]["content"] = enc
	}
	if !changed {
		return body
	}
	encMsgs, err := json.Marshal(msgs)
	if err != nil {
		return body
	}
	req["messages"] = encMsgs
	out, err := json.Marshal(req)
	if err != nil {
		return body
	}
	return out
}

// ---- Anthropic -> Gemini request translation ----

type geminiAnthBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Signature string          `json:"signature,omitempty"`
	Data      string          `json:"data,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
	Source    *anthImage      `json:"source,omitempty"`
}

type geminiAnthReq struct {
	Model         string          `json:"model"`
	System        json.RawMessage `json:"system"`
	Messages      []anthMessage   `json:"messages"`
	Tools         []anthTool      `json:"tools"`
	ToolChoice    json.RawMessage `json:"tool_choice"`
	MaxTokens     int             `json:"max_tokens"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	StopSequences []string        `json:"stop_sequences"`
	Stream        bool            `json:"stream"`
	Effort        json.RawMessage `json:"effort"`
	OutputConfig  struct {
		Effort json.RawMessage `json:"effort"`
	} `json:"output_config"`
	Thinking struct {
		Type         string `json:"type"`
		BudgetTokens int    `json:"budget_tokens"`
	} `json:"thinking"`
	Thread struct {
		Type string `json:"type"`
	} `json:"thread"`
}

// isAnthropicThreadContinue reports whether body uses Anthropic's stateful
// message-threads continue protocol (sending only delta messages/no tools).
func isAnthropicThreadContinue(body []byte) bool {
	var t struct {
		Thread struct {
			Type string `json:"type"`
		} `json:"thread"`
	}
	return json.Unmarshal(body, &t) == nil && strings.EqualFold(t.Thread.Type, "continue")
}

func decodeGeminiAnthBlocks(raw json.RawMessage) ([]geminiAnthBlock, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []geminiAnthBlock{{Type: "text", Text: s}}, nil
	}
	var blocks []geminiAnthBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, err
	}
	return blocks, nil
}

// geminiThinkingLevel maps Claude Code's effort / thinking hint to each
// Gemini 4 model's supported thinkingLevel enum (12-provider-google.md §3).
func geminiThinkingLevel(model string, ar *geminiAnthReq) string {
	effort := strings.ToLower(rawScalar(ar.OutputConfig.Effort))
	if effort == "" {
		effort = strings.ToLower(rawScalar(ar.Effort))
	}
	level := ""
	switch effort {
	case "low", "minimal":
		level = "LOW"
	case "medium":
		level = "MEDIUM"
	case "high":
		level = "HIGH"
	case "xhigh", "max":
		level = "XHIGH"
	case "":
		switch {
		case strings.EqualFold(ar.Thinking.Type, "disabled"):
			level = "LOW"
		case ar.Thinking.BudgetTokens > 0:
			switch {
			case ar.Thinking.BudgetTokens <= 2048:
				level = "LOW"
			case ar.Thinking.BudgetTokens <= 8192:
				level = "MEDIUM"
			default:
				level = "HIGH"
			}
		case strings.EqualFold(ar.Thinking.Type, "adaptive"), strings.EqualFold(ar.Thinking.Type, "enabled"):
			// Thinking explicitly requested without an effort or budget hint:
			// leave thinkingLevel unset so the model uses its native default.
			level = ""
		default:
			// Neither thinking nor effort requested (e.g. non-thinking /
			// structured-output callers): default to LOW so Gemini 4's
			// always-on thinking doesn't spend a HIGH budget unexpectedly.
			level = "LOW"
		}
	}
	// gemini-4-carbon supports low, medium, high (clamp XHIGH -> HIGH).
	if level == "XHIGH" && model == "gemini-4-carbon" {
		level = "HIGH"
	}
	return level
}

func translateAnthropicToGemini(body []byte) ([]byte, bool, string, error) {
	var ar geminiAnthReq
	if err := json.Unmarshal(body, &ar); err != nil {
		return nil, false, "", fmt.Errorf("bad Anthropic body: %w", err)
	}
	if ar.Model == "" {
		return nil, false, "", fmt.Errorf("missing model")
	}

	toolNames := map[string]string{} // tool_use.id -> tool_use.name
	type gemTurn struct {
		Role  string           `json:"role"`
		Parts []map[string]any `json:"parts"`
	}
	var contents []gemTurn
	appendParts := func(role string, parts []map[string]any) {
		if len(parts) == 0 {
			return
		}
		if len(contents) > 0 && contents[len(contents)-1].Role == role {
			contents[len(contents)-1].Parts = append(contents[len(contents)-1].Parts, parts...)
			return
		}
		contents = append(contents, gemTurn{Role: role, Parts: parts})
	}

	for _, m := range ar.Messages {
		blocks, err := decodeGeminiAnthBlocks(m.Content)
		if err != nil {
			return nil, false, "", fmt.Errorf("bad message content: %w", err)
		}
		role := "user"
		if m.Role == "assistant" {
			role = "model"
		}
		// Pre-scan assistant blocks for apg1: signatures bound to functionCall
		// or trailing text parts.
		fcSigs := map[string]string{}
		var textSig string
		if role == "model" {
			for _, b := range blocks {
				if b.Type == "redacted_thinking" {
					if c, ok := decodeGeminiSig(b.Data); ok {
						switch c.Kind {
						case "f":
							if c.Call != "" {
								fcSigs[c.Call] = c.Sig
							}
						case "p":
							textSig = c.Sig
						}
					}
				}
			}
		}

		var parts []map[string]any
		sawGeminiSig := false
		sawFuncCall := false
		lastTextIdx := -1

		for _, b := range blocks {
			switch b.Type {
			case "thinking":
				if role != "model" {
					continue
				}
				if c, ok := decodeGeminiSig(b.Signature); ok && c.Kind == "t" {
					p := map[string]any{"thought": true, "thoughtSignature": c.Sig}
					if b.Thinking != "" {
						p["text"] = b.Thinking
					}
					parts = append(parts, p)
					sawGeminiSig = true
				}
			case "redacted_thinking":
				if role != "model" {
					continue
				}
				if c, ok := decodeGeminiSig(b.Data); ok && c.Kind == "t" {
					parts = append(parts, map[string]any{"thought": true, "thoughtSignature": c.Sig})
					sawGeminiSig = true
				}
			case "text":
				if b.Text == "" && role == "model" {
					continue
				}
				parts = append(parts, map[string]any{"text": b.Text})
				lastTextIdx = len(parts) - 1
			case "image":
				if b.Source != nil && b.Source.Type == "base64" && b.Source.Data != "" {
					mt := b.Source.MediaType
					if mt == "" {
						mt = "image/png"
					}
					parts = append(parts, map[string]any{
						"inlineData": map[string]any{"mimeType": mt, "data": b.Source.Data},
					})
				}
			case "tool_use":
				if b.ID != "" && b.Name != "" {
					toolNames[b.ID] = b.Name
				}
				args := map[string]any{}
				if len(b.Input) > 0 {
					var v map[string]any
					if json.Unmarshal(b.Input, &v) == nil && v != nil {
						args = v
					}
				}
				fc := map[string]any{"name": b.Name, "args": args}
				if b.ID != "" {
					fc["id"] = b.ID
				}
				p := map[string]any{"functionCall": fc}
				if sig, ok := fcSigs[b.ID]; ok {
					p["thoughtSignature"] = sig
					sawGeminiSig = true
				} else if !sawFuncCall && !sawGeminiSig {
					// First functionCall of a historical turn originally served
					// by a non-Gemini model: supply Google's dummy validator.
					p["thoughtSignature"] = geminiSkipThoughtSig
				}
				sawFuncCall = true
				parts = append(parts, p)
			case "tool_result":
				name := toolNames[b.ToolUseID]
				if name == "" {
					name = "unknown_tool"
				}
				textOut, imgs := geminiToolResultParts(b.Content)
				respObj := map[string]any{"result": textOut}
				if b.IsError {
					respObj["is_error"] = true
				}
				fr := map[string]any{"name": name, "response": respObj}
				if b.ToolUseID != "" {
					fr["id"] = b.ToolUseID
				}
				parts = append(parts, map[string]any{"functionResponse": fr})
				parts = append(parts, imgs...)
			}
		}
		if role == "model" && textSig != "" && lastTextIdx >= 0 {
			parts[lastTextIdx]["thoughtSignature"] = textSig
		}
		appendParts(role, parts)
	}

	out := map[string]any{"contents": contents}
	if sys := flattenGeminiSystem(ar.System); sys != "" {
		out["systemInstruction"] = map[string]any{
			"parts": []map[string]any{{"text": sys}},
		}
	}

	genCfg := map[string]any{}
	// Omit maxOutputTokens (like codex.go omits max_tokens): Gemini 4 thinking
	// is always on and counts against maxOutputTokens, so forwarding a small
	// caller max_tokens (e.g. 1500 from a non-thinking structured caller) can
	// burn the entire cap on thoughts before emitting the answer or tool call.
	if ar.Temperature != nil {
		genCfg["temperature"] = *ar.Temperature
	}
	if ar.TopP != nil {
		genCfg["topP"] = *ar.TopP
	}
	if len(ar.StopSequences) > 0 {
		genCfg["stopSequences"] = ar.StopSequences
	}
	thinkCfg := map[string]any{"includeThoughts": true}
	if lvl := geminiThinkingLevel(ar.Model, &ar); lvl != "" {
		thinkCfg["thinkingLevel"] = lvl
	}
	genCfg["thinkingConfig"] = thinkCfg
	out["generationConfig"] = genCfg

	var decls []map[string]any
	for _, tl := range ar.Tools {
		if (tl.Type == "" || tl.Type == "custom") && tl.Name != "" {
			d := map[string]any{"name": tl.Name}
			if tl.Description != "" {
				d["description"] = tl.Description
			}
			if len(tl.InputSchema) > 0 {
				if clean := sanitizeGeminiSchema(tl.InputSchema); clean != nil {
					d["parameters"] = clean
				}
			}
			decls = append(decls, d)
		}
	}
	if len(decls) > 0 {
		out["tools"] = []map[string]any{{"functionDeclarations": decls}}
		if tc := translateGeminiToolChoice(ar.ToolChoice); tc != nil {
			out["toolConfig"] = tc
		}
	}

	enc, err := json.Marshal(out)
	if err != nil {
		return nil, false, "", err
	}
	return enc, ar.Stream, ar.Model, nil
}

// flattenGeminiSystem joins system text blocks while stripping Claude Code's
// per-turn x-anthropic-billing-header block (whose changing cch/turn hash at
// byte 0 of systemInstruction otherwise busts Gemini's 95% implicit prefix cache).
func flattenGeminiSystem(raw json.RawMessage) string {
	blocks, err := anthBlocks(raw)
	if err != nil {
		return ""
	}
	parts := make([]string, 0, len(blocks))
	for _, b := range blocks {
		if b.Type != "text" || b.Text == "" {
			continue
		}
		if strings.HasPrefix(strings.TrimSpace(b.Text), "x-anthropic-billing-header:") {
			continue
		}
		parts = append(parts, b.Text)
	}
	return strings.Join(parts, "\n")
}

func geminiToolResultParts(raw json.RawMessage) (string, []map[string]any) {
	if len(raw) == 0 {
		return "", nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	blocks, err := decodeGeminiAnthBlocks(raw)
	if err != nil {
		return string(raw), nil
	}
	var texts []string
	var imgs []map[string]any
	for _, b := range blocks {
		switch b.Type {
		case "text":
			if b.Text != "" {
				texts = append(texts, b.Text)
			}
		case "image":
			if b.Source != nil && b.Source.Type == "base64" && b.Source.Data != "" {
				mt := b.Source.MediaType
				if mt == "" {
					mt = "image/png"
				}
				imgs = append(imgs, map[string]any{
					"inlineData": map[string]any{"mimeType": mt, "data": b.Source.Data},
				})
			}
		}
	}
	return strings.Join(texts, "\n"), imgs
}

func translateGeminiToolChoice(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	var bare string
	if json.Unmarshal(raw, &bare) == nil && bare != "" {
		switch bare {
		case "auto":
			return map[string]any{"functionCallingConfig": map[string]any{"mode": "AUTO"}}
		case "none":
			return map[string]any{"functionCallingConfig": map[string]any{"mode": "NONE"}}
		case "any":
			return map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY"}}
		}
		return nil
	}
	var tc struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &tc) != nil {
		return nil
	}
	switch tc.Type {
	case "auto":
		return map[string]any{"functionCallingConfig": map[string]any{"mode": "AUTO"}}
	case "none":
		return map[string]any{"functionCallingConfig": map[string]any{"mode": "NONE"}}
	case "any":
		return map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY"}}
	case "tool":
		if tc.Name != "" {
			return map[string]any{"functionCallingConfig": map[string]any{
				"mode":                 "ANY",
				"allowedFunctionNames": []string{tc.Name},
			}}
		}
	}
	return nil
}

// sanitizeGeminiSchema converts a JSON Schema into the OpenAPI 3.0 subset
// accepted by Gemini's functionDeclarations[].parameters: resolves local
// #/$defs and #/definitions refs, strips unsupported keywords, converts type
// arrays containing "null" to nullable:true, and ensures required entries name
// defined properties.
func sanitizeGeminiSchema(raw json.RawMessage) map[string]any {
	var root map[string]any
	if json.Unmarshal(raw, &root) != nil || root == nil {
		return nil
	}
	defs := map[string]map[string]any{}
	for _, key := range []string{"$defs", "definitions"} {
		if m, ok := root[key].(map[string]any); ok {
			for k, v := range m {
				if dm, ok := v.(map[string]any); ok {
					defs[k] = dm
				}
			}
		}
	}
	cleaned := cleanGeminiSchemaNode(root, defs, map[string]bool{})
	if cleaned == nil {
		return nil
	}
	if _, hasType := cleaned["type"]; !hasType {
		cleaned["type"] = "object"
	}
	// Gemini rejects OBJECT schemas with empty properties maps; a parameterless
	// function should omit parameters altogether rather than sending empty {}.
	if cleaned["type"] == "object" {
		props, _ := cleaned["properties"].(map[string]any)
		if len(props) == 0 {
			return nil
		}
	}
	return cleaned
}

var geminiAllowedSchemaFormats = map[string]bool{
	"enum": true, "date-time": true,
	"int32": true, "int64": true, "float": true, "double": true,
}

func cleanGeminiSchemaNode(node map[string]any, defs map[string]map[string]any, seen map[string]bool) map[string]any {
	if node == nil {
		return nil
	}
	if ref, ok := node["$ref"].(string); ok && ref != "" {
		name := ""
		switch {
		case strings.HasPrefix(ref, "#/$defs/"):
			name = strings.TrimPrefix(ref, "#/$defs/")
		case strings.HasPrefix(ref, "#/definitions/"):
			name = strings.TrimPrefix(ref, "#/definitions/")
		}
		if name != "" && !seen[name] {
			if target, ok := defs[name]; ok {
				nextSeen := make(map[string]bool, len(seen)+1)
				for k, v := range seen {
					nextSeen[k] = v
				}
				nextSeen[name] = true
				resolved := cleanGeminiSchemaNode(target, defs, nextSeen)
				if desc, ok := node["description"].(string); ok && desc != "" {
					resolved["description"] = desc
				}
				return resolved
			}
		}
		return map[string]any{"type": "object"}
	}

	out := map[string]any{}
	if desc, ok := node["description"].(string); ok && desc != "" {
		out["description"] = desc
	}

	// Normalize type: string or ["string", "null"] -> type + nullable.
	switch tv := node["type"].(type) {
	case string:
		if tv != "" && tv != "null" {
			out["type"] = tv
		}
	case []any:
		nullable := false
		chosen := ""
		for _, item := range tv {
			s, _ := item.(string)
			if s == "null" {
				nullable = true
			} else if chosen == "" && s != "" {
				chosen = s
			}
		}
		if chosen != "" {
			out["type"] = chosen
		}
		if nullable {
			out["nullable"] = true
		}
	}
	if n, ok := node["nullable"].(bool); ok && n {
		out["nullable"] = true
	}

	// Handle anyOf / oneOf with a null branch cleanly (e.g. Pydantic Optional[T]).
	for _, comb := range []string{"anyOf", "oneOf"} {
		arr, ok := node[comb].([]any)
		if !ok || len(arr) == 0 {
			continue
		}
		var nonNull []map[string]any
		hasNull := false
		for _, item := range arr {
			im, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if im["type"] == "null" {
				hasNull = true
				continue
			}
			if c := cleanGeminiSchemaNode(im, defs, seen); c != nil {
				nonNull = append(nonNull, c)
			}
		}
		if len(nonNull) == 1 {
			for k, v := range nonNull[0] {
				if _, exists := out[k]; !exists {
					out[k] = v
				}
			}
			if hasNull {
				out["nullable"] = true
			}
		} else if len(nonNull) > 1 {
			out["anyOf"] = nonNull
			if hasNull {
				out["nullable"] = true
			}
		}
		break
	}

	if cval, hasConst := node["const"]; hasConst {
		if s, ok := cval.(string); ok {
			out["enum"] = []string{s}
			if _, hasType := out["type"]; !hasType {
				out["type"] = "string"
			}
		}
	}
	if enumArr, ok := node["enum"].([]any); ok && len(enumArr) > 0 {
		// Gemini OpenAPI 3.0 only accepts enum on type: "string".
		if t, _ := out["type"].(string); t == "" || t == "string" {
			var strs []string
			for _, v := range enumArr {
				if v == nil {
					out["nullable"] = true
					continue
				}
				if s, ok := v.(string); ok {
					strs = append(strs, s)
				} else {
					b, _ := json.Marshal(v)
					strs = append(strs, string(b))
				}
			}
			if len(strs) > 0 {
				out["enum"] = strs
				out["type"] = "string"
			}
		}
	}
	if f, ok := node["format"].(string); ok && geminiAllowedSchemaFormats[f] {
		out["format"] = f
	}
	for _, numKey := range []string{"minimum", "maximum", "minItems", "maxItems", "minLength", "maxLength"} {
		if v, ok := node[numKey]; ok {
			out[numKey] = v
		}
	}
	if pat, ok := node["pattern"].(string); ok && pat != "" {
		out["pattern"] = pat
	}

	if props, ok := node["properties"].(map[string]any); ok {
		cleanProps := map[string]any{}
		for pk, pv := range props {
			if pm, ok := pv.(map[string]any); ok {
				if cp := cleanGeminiSchemaNode(pm, defs, seen); cp != nil {
					cleanProps[pk] = cp
				}
			}
		}
		if len(cleanProps) > 0 {
			out["properties"] = cleanProps
			if reqArr, ok := node["required"].([]any); ok {
				var req []string
				for _, r := range reqArr {
					if rs, ok := r.(string); ok && cleanProps[rs] != nil {
						req = append(req, rs)
					}
				}
				if len(req) > 0 {
					out["required"] = req
				}
			}
		}
		if _, hasType := out["type"]; !hasType {
			out["type"] = "object"
		}
	}
	switch iv := node["items"].(type) {
	case map[string]any:
		if ci := cleanGeminiSchemaNode(iv, defs, seen); ci != nil {
			out["items"] = ci
			if _, hasType := out["type"]; !hasType {
				out["type"] = "array"
			}
		}
	case []any:
		for _, elem := range iv {
			if em, ok := elem.(map[string]any); ok {
				if ci := cleanGeminiSchemaNode(em, defs, seen); ci != nil {
					out["items"] = ci
					if _, hasType := out["type"]; !hasType {
						out["type"] = "array"
					}
					break
				}
			}
		}
	}
	if out["items"] == nil {
		if pref, ok := node["prefixItems"].([]any); ok {
			for _, elem := range pref {
				if em, ok := elem.(map[string]any); ok {
					if ci := cleanGeminiSchemaNode(em, defs, seen); ci != nil {
						out["items"] = ci
						if _, hasType := out["type"]; !hasType {
							out["type"] = "array"
						}
						break
					}
				}
			}
		}
	}
	// Gemini rejects type: "array" without an items schema (seen on Claude Code
	// built-in/MCP tool definitions such as batch/items fields).
	if out["type"] == "array" && out["items"] == nil {
		out["items"] = map[string]any{"type": "object"}
	}
	if _, hasType := out["type"]; !hasType && out["anyOf"] == nil {
		out["type"] = "string"
	}
	return out
}

// ---- Gemini -> Anthropic response translation ----

type geminiSSEChunk struct {
	Candidates []struct {
		Content struct {
			Role  string       `json:"role"`
			Parts []geminiPart `json:"parts"`
		} `json:"content"`
		FinishReason  string `json:"finishReason"`
		FinishMessage string `json:"finishMessage"`
	} `json:"candidates"`
	PromptFeedback *struct {
		BlockReason        string `json:"blockReason"`
		BlockReasonMessage string `json:"blockReasonMessage"`
	} `json:"promptFeedback"`
	UsageMetadata *geminiUsageMeta `json:"usageMetadata"`
	ModelVersion  string           `json:"modelVersion"`
	ResponseID    string           `json:"responseId"`
}

type geminiPart struct {
	Text             string              `json:"text,omitempty"`
	Thought          bool                `json:"thought,omitempty"`
	ThoughtSignature string              `json:"thoughtSignature,omitempty"`
	FunctionCall     *geminiFunctionCall `json:"functionCall,omitempty"`
}

type geminiFunctionCall struct {
	ID   string          `json:"id,omitempty"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

type geminiUsageMeta struct {
	PromptTokenCount        int `json:"promptTokenCount"`
	CandidatesTokenCount    int `json:"candidatesTokenCount"`
	ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
	CachedContentTokenCount int `json:"cachedContentTokenCount"`
	ToolUsePromptTokenCount int `json:"toolUsePromptTokenCount"`
	TotalTokenCount         int `json:"totalTokenCount"`
}

func geminiTokensFromMeta(u *geminiUsageMeta) codexTokens {
	if u == nil {
		return codexTokens{}
	}
	totalIn := max(u.PromptTokenCount+u.ToolUsePromptTokenCount, 0)
	cached := min(max(u.CachedContentTokenCount, 0), totalIn)
	return codexTokens{
		in:            totalIn - cached,
		cacheRead:     cached,
		cacheWrite:    0,
		out:           max(u.CandidatesTokenCount, 0),
		cacheReported: true,
	}
}

func geminiIsOverWindow(msg string) bool {
	low := strings.ToLower(msg)
	return strings.Contains(low, "exceeds the maximum number of tokens") ||
		strings.Contains(low, "input token count") && strings.Contains(low, "exceed") ||
		strings.Contains(low, "token limit") && strings.Contains(low, "exceed")
}

func geminiAnthropicErrType(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden, http.StatusPaymentRequired:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case http.StatusServiceUnavailable:
		return "overloaded_error"
	default:
		return "api_error"
	}
}

func geminiStopReason(finishReason string, sawTool bool) string {
	switch finishReason {
	case "MAX_TOKENS":
		return "max_tokens"
	case "STOP", "":
		if sawTool {
			return "tool_use"
		}
		return "end_turn"
	default:
		if sawTool {
			return "tool_use"
		}
		return "end_turn"
	}
}

func translateGeminiResponse(resp *http.Response, clientStream bool, model, member string, ratio float64, mark *scaleMark, hs *hopScore, up *upstreamTrace, led *ledgerHop, srv *servedCap) *http.Response {
	if !clientStream {
		defer resp.Body.Close()
		status, body := aggregateGeminiSSE(resp.Body, model, ratio, mark, up, led, srv)
		out := &http.Response{
			StatusCode:    status,
			Status:        strconv.Itoa(status) + " " + http.StatusText(status),
			Proto:         resp.Proto,
			ProtoMajor:    resp.ProtoMajor,
			ProtoMinor:    resp.ProtoMinor,
			Header:        http.Header{"Content-Type": {"application/json"}, "Content-Length": {strconv.Itoa(len(body))}},
			Body:          io.NopCloser(bytes.NewReader(body)),
			ContentLength: int64(len(body)),
			Request:       resp.Request,
		}
		if member != "" {
			out.Header.Set("X-Switch-Member", member)
		}
		return out
	}

	pr, pw := io.Pipe()
	go func() {
		defer resp.Body.Close()
		_ = pw.CloseWithError(translateGeminiSSE(resp.Body, pw, model, ratio, mark, hs, up, led, srv))
	}()
	out := &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         resp.Proto,
		ProtoMajor:    resp.ProtoMajor,
		ProtoMinor:    resp.ProtoMinor,
		Header:        http.Header{"Content-Type": {"text/event-stream"}, "Cache-Control": {"no-cache"}},
		Body:          pr,
		ContentLength: -1,
		Request:       resp.Request,
	}
	if member != "" {
		out.Header.Set("X-Switch-Member", member)
	}
	return out
}

type geminiStream struct {
	w            io.Writer
	model        string
	msgID        string
	ratio        float64
	mark         *scaleMark
	led          *ledgerHop
	srv          *servedCap
	note         *responseNote
	started      bool
	open         string // "" | "thinking" | "text"
	idx          int
	blocksOpened int
	toolSeq      int
	sawTool      bool
	textBytes    int
	finishReason string
	usage        *geminiUsageMeta
	ended        bool
	failed       bool
	writeErr     error
}

func (g *geminiStream) emit(event string, payload any) {
	if g.writeErr != nil {
		return
	}
	b, err := json.Marshal(payload)
	if err != nil {
		g.writeErr = err
		return
	}
	_, g.writeErr = io.WriteString(g.w, "event: "+event+"\ndata: "+string(b)+"\n\n")
}

func (g *geminiStream) ensureStart(respID, modelVer string) {
	if g.started {
		return
	}
	g.started = true
	id := g.msgID
	if id == "" {
		if respID != "" {
			id = "msg_gem_" + respID
		} else {
			id = "msg_gemini"
		}
	}
	m := g.model
	if m == "" {
		m = modelVer
	}
	if m == "" {
		m = "gemini"
	}
	g.emit("message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": id, "type": "message", "role": "assistant", "model": m,
			"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
			"usage": map[string]int{"input_tokens": 0, "output_tokens": 0},
		},
	})
}

func (g *geminiStream) closeBlock() {
	if g.open == "" {
		return
	}
	g.emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": g.idx})
	g.idx++
	g.open = ""
}

func (g *geminiStream) emitRedactedCarrier(c geminiSigCarrier) {
	g.closeBlock()
	g.blocksOpened++
	g.emit("content_block_start", map[string]any{
		"type":          "content_block_start",
		"index":         g.idx,
		"content_block": map[string]any{"type": "redacted_thinking", "data": encodeGeminiSig(c)},
	})
	g.emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": g.idx})
	g.idx++
}

func (g *geminiStream) handleChunk(ch geminiSSEChunk) {
	if ch.UsageMetadata != nil {
		u := *ch.UsageMetadata
		g.usage = &u
	}
	if pf := ch.PromptFeedback; pf != nil && pf.BlockReason != "" {
		msg := "Google blocked the prompt: " + pf.BlockReason
		if pf.BlockReasonMessage != "" {
			msg += ": " + pf.BlockReasonMessage
		}
		g.srv.inBand(http.StatusBadRequest, pf.BlockReason, g.blocksOpened > 0 || g.open != "")
		g.emit("error", map[string]any{
			"type":  "error",
			"error": map[string]any{"type": "invalid_request_error", "message": msg},
		})
		g.ended, g.failed = true, true
		return
	}
	if len(ch.Candidates) == 0 {
		return
	}
	cand := ch.Candidates[0]
	if cand.FinishReason != "" {
		g.finishReason = cand.FinishReason
	}
	for _, part := range cand.Content.Parts {
		g.ensureStart(ch.ResponseID, ch.ModelVersion)
		switch {
		case part.Thought:
			if g.open != "thinking" {
				g.closeBlock()
				g.blocksOpened++
				g.emit("content_block_start", map[string]any{
					"type":          "content_block_start",
					"index":         g.idx,
					"content_block": map[string]any{"type": "thinking", "thinking": ""},
				})
				g.open = "thinking"
			}
			if part.Text != "" {
				g.emit("content_block_delta", map[string]any{
					"type":  "content_block_delta",
					"index": g.idx,
					"delta": map[string]any{"type": "thinking_delta", "thinking": part.Text},
				})
			}
			if part.ThoughtSignature != "" {
				g.emit("content_block_delta", map[string]any{
					"type":  "content_block_delta",
					"index": g.idx,
					"delta": map[string]any{
						"type":      "signature_delta",
						"signature": encodeGeminiSig(geminiSigCarrier{Kind: "t", Sig: part.ThoughtSignature}),
					},
				})
				g.closeBlock()
			}
		case part.FunctionCall != nil:
			g.closeBlock()
			g.sawTool = true
			g.toolSeq++
			callID := part.FunctionCall.ID
			if callID == "" {
				callID = fmt.Sprintf("toolu_gem_%d", g.toolSeq)
			}
			if part.ThoughtSignature != "" {
				g.emitRedactedCarrier(geminiSigCarrier{Kind: "f", Sig: part.ThoughtSignature, Call: callID})
			}
			g.blocksOpened++
			g.emit("content_block_start", map[string]any{
				"type":  "content_block_start",
				"index": g.idx,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    callID,
					"name":  part.FunctionCall.Name,
					"input": map[string]any{},
				},
			})
			argsStr := "{}"
			if len(part.FunctionCall.Args) > 0 {
				argsStr = string(part.FunctionCall.Args)
			}
			g.emit("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": g.idx,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": argsStr},
			})
			g.emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": g.idx})
			g.idx++
		case part.Text != "":
			if g.open != "text" {
				g.closeBlock()
				g.blocksOpened++
				g.emit("content_block_start", map[string]any{
					"type":          "content_block_start",
					"index":         g.idx,
					"content_block": map[string]any{"type": "text", "text": ""},
				})
				g.open = "text"
			}
			if g.note != nil {
				g.textBytes += len(part.Text)
			}
			g.emit("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": g.idx,
				"delta": map[string]any{"type": "text_delta", "text": part.Text},
			})
			// Do not emit a trailing redacted_thinking carrier after text:
			// Gemini only enforces thoughtSignature on functionCall parts, and a
			// trailing redacted_thinking block causes Claude Code -p to treat the
			// final block as non-text and print empty stdout.
		case part.ThoughtSignature != "":
			// Ignore bare trailing signatures after text for the same reason.
		}
	}
}

func (g *geminiStream) finish() {
	if g.ended {
		return
	}
	if g.usage != nil {
		charge, basis, usageMap := geminiChatCharge(g.model, g.usage)
		g.led.settleCharge(charge, basis, "", usageMap)
		g.srv.noteGemini(g.model, g.usage)
	}
	g.ensureStart("", "")
	g.closeBlock()
	stop := geminiStopReason(g.finishReason, g.sawTool)
	var usagePayload any
	if g.usage != nil {
		u := geminiTokensFromMeta(g.usage)
		g.mark.noteRawIn(u.in)
		g.mark.noteRawCache(u.cacheRead, u.cacheWrite)
		u = u.scaledInput(g.ratio)
		g.mark.resolveOK("translated")
		usagePayload = anthUsage(u)
	} else {
		g.mark.failOpen("no_usage")
		usagePayload = map[string]int{"input_tokens": 0, "output_tokens": 0}
	}
	if g.note != nil && g.textBytes > 0 && stop != "tool_use" && g.writeErr == nil && !g.note.noted.Load() {
		emitNoteFrames(g.emit, g.idx, g.note.text)
		g.idx++
		if g.writeErr == nil {
			g.note.emitted()
		}
	}
	g.emit("message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": stop, "stop_sequence": nil},
		"usage": usagePayload,
	})
	g.emit("message_stop", map[string]any{"type": "message_stop"})
	g.ended = true
}

func classifyGeminiExit(g *geminiStream, readErr, ctxErr error) hopOutcome {
	o := hopOutcome{phase: "post_head", final: true}
	switch {
	case g.ended && !g.failed:
		o.row, o.sig, o.evidence = "5", sigHealthy, evOK
	case g.failed:
		o.row, o.sig, o.cause, o.ladder, o.evidence = "19", sigClient, "gemini_stream_error", ladderReturn, evNone
	case g.writeErr != nil || ctxErr != nil:
		o.row, o.sig, o.ladder, o.evidence = "1", sigCancelled, ladderStop, evNone
	case readErr != nil:
		o.row, o.sig, o.cause, o.ladder, o.evidence = "3", sigDegraded, "stream_read_error", ladderReturn, evDeg
	default:
		o.row, o.sig, o.cause, o.ladder, o.evidence = "3", sigDegraded, "stream_truncated", ladderReturn, evDeg
	}
	return o
}

func translateGeminiSSE(r io.Reader, w io.Writer, model string, ratio float64, mark *scaleMark, hs *hopScore, up *upstreamTrace, led *ledgerHop, srv *servedCap) (err error) {
	g := &geminiStream{w: w, model: model, ratio: ratio, mark: mark, led: led, srv: srv}
	defer func() {
		if g.writeErr != nil {
			led.abandon("the client left before the response ended")
			srv.incomplete(servedWhyLeft)
		} else {
			led.abandon("the stream ended before completion")
			srv.incomplete(servedWhyCut)
		}
	}()
	if hs != nil {
		if hs.cc != nil {
			g.note = hs.cc.note
		}
		defer func() {
			var ctxErr error
			if ctx := hs.hopCtx(); ctx != nil {
				ctxErr = ctx.Err()
			}
			hs.settle(classifyGeminiExit(g, err, ctxErr))
		}()
	}
	err = parseSSE(r, func(data []byte) bool {
		var ch geminiSSEChunk
		if json.Unmarshal(data, &ch) != nil {
			up.event("", time.Now())
			return true
		}
		evName := "chunk"
		if len(ch.Candidates) > 0 && ch.Candidates[0].FinishReason != "" {
			evName = ch.Candidates[0].FinishReason
		}
		up.event(evName, time.Now())
		g.handleChunk(ch)
		return g.writeErr == nil && !g.ended
	})
	up.ended(g.finishReason != "" || g.ended, g.writeErr, err, time.Now())
	if g.writeErr != nil {
		return g.writeErr
	}
	if !g.ended {
		if err != nil && !g.started {
			g.emit("error", map[string]any{
				"type":  "error",
				"error": map[string]any{"type": "api_error", "message": "google gemini upstream: " + err.Error()},
			})
			return firstErr(g.writeErr, err)
		}
		if err == nil && (g.started || g.finishReason != "" || g.usage != nil) {
			g.finish()
		} else if !g.started {
			g.emit("error", map[string]any{
				"type":  "error",
				"error": map[string]any{"type": "api_error", "message": "google gemini upstream: stream ended before any response event"},
			})
		} else {
			g.finish()
		}
	}
	return firstErr(g.writeErr, err)
}

func aggregateGeminiSSE(r io.Reader, model string, ratio float64, mark *scaleMark, up *upstreamTrace, led *ledgerHop, srv *servedCap) (int, []byte) {
	defer led.abandon("the stream ended before completion")
	defer srv.incomplete(servedWhyCut)

	var blocks []map[string]any
	var curText strings.Builder
	var curThink strings.Builder
	flushText := func() {
		if curText.Len() > 0 {
			blocks = append(blocks, map[string]any{"type": "text", "text": curText.String()})
			curText.Reset()
		}
	}
	flushThink := func(sig string) {
		if curThink.Len() > 0 || sig != "" {
			blk := map[string]any{"type": "thinking", "thinking": curThink.String()}
			if sig != "" {
				blk["signature"] = encodeGeminiSig(geminiSigCarrier{Kind: "t", Sig: sig})
			}
			blocks = append(blocks, blk)
			curThink.Reset()
		}
	}

	var usage *geminiUsageMeta
	var finishReason, msgID, modelVer, blockedMsg string
	sawTool := false
	toolSeq := 0

	err := parseSSE(r, func(data []byte) bool {
		var ch geminiSSEChunk
		if json.Unmarshal(data, &ch) != nil {
			up.event("", time.Now())
			return true
		}
		if ch.ResponseID != "" && msgID == "" {
			msgID = "msg_gem_" + ch.ResponseID
		}
		if ch.ModelVersion != "" {
			modelVer = ch.ModelVersion
		}
		if ch.UsageMetadata != nil {
			u := *ch.UsageMetadata
			usage = &u
		}
		if pf := ch.PromptFeedback; pf != nil && pf.BlockReason != "" {
			blockedMsg = "Google blocked the prompt: " + pf.BlockReason
			if pf.BlockReasonMessage != "" {
				blockedMsg += ": " + pf.BlockReasonMessage
			}
			srv.inBand(http.StatusBadRequest, pf.BlockReason, false)
			up.event("blocked", time.Now())
			return false
		}
		if len(ch.Candidates) == 0 {
			return true
		}
		cand := ch.Candidates[0]
		if cand.FinishReason != "" {
			finishReason = cand.FinishReason
			up.event(cand.FinishReason, time.Now())
		} else {
			up.event("chunk", time.Now())
		}
		for _, part := range cand.Content.Parts {
			switch {
			case part.Thought:
				flushText()
				curThink.WriteString(part.Text)
				if part.ThoughtSignature != "" {
					flushThink(part.ThoughtSignature)
				}
			case part.FunctionCall != nil:
				flushThink("")
				flushText()
				sawTool = true
				toolSeq++
				callID := part.FunctionCall.ID
				if callID == "" {
					callID = fmt.Sprintf("toolu_gem_%d", toolSeq)
				}
				if part.ThoughtSignature != "" {
					blocks = append(blocks, map[string]any{
						"type": "redacted_thinking",
						"data": encodeGeminiSig(geminiSigCarrier{Kind: "f", Sig: part.ThoughtSignature, Call: callID}),
					})
				}
				var input any = map[string]any{}
				if len(part.FunctionCall.Args) > 0 {
					var v any
					if json.Unmarshal(part.FunctionCall.Args, &v) == nil && v != nil {
						input = v
					}
				}
				blocks = append(blocks, map[string]any{
					"type": "tool_use", "id": callID, "name": part.FunctionCall.Name, "input": input,
				})
			case part.Text != "":
				flushThink("")
				curText.WriteString(part.Text)
			case part.ThoughtSignature != "":
				// Do not emit trailing redacted_thinking after text (see handleChunk).
			}
		}
		return true
	})
	flushThink("")
	flushText()
	up.ended(blockedMsg != "" || finishReason != "" || len(blocks) > 0, nil, err, time.Now())

	if blockedMsg != "" {
		b, _ := json.Marshal(map[string]any{
			"type":  "error",
			"error": map[string]any{"type": "invalid_request_error", "message": blockedMsg},
		})
		return http.StatusBadRequest, b
	}
	if err != nil && len(blocks) == 0 && finishReason == "" {
		b, _ := json.Marshal(map[string]any{
			"type":  "error",
			"error": map[string]any{"type": "api_error", "message": "google gemini upstream: " + err.Error()},
		})
		return http.StatusBadGateway, b
	}
	if usage != nil {
		charge, basis, usageMap := geminiChatCharge(model, usage)
		led.settleCharge(charge, basis, "", usageMap)
		srv.noteGemini(model, usage)
	}
	if msgID == "" {
		msgID = "msg_gemini"
	}
	outModel := model
	if outModel == "" {
		outModel = modelVer
	}
	if blocks == nil {
		blocks = []map[string]any{}
	}
	var usagePayload any
	if usage != nil {
		u := geminiTokensFromMeta(usage)
		mark.noteRawIn(u.in)
		mark.noteRawCache(u.cacheRead, u.cacheWrite)
		u = u.scaledInput(ratio)
		mark.resolveOK("translated")
		usagePayload = anthUsage(u)
	} else {
		mark.failOpen("no_usage")
		usagePayload = map[string]int{"input_tokens": 0, "output_tokens": 0}
	}
	b, _ := json.Marshal(map[string]any{
		"id":            msgID,
		"type":          "message",
		"role":          "assistant",
		"model":         outModel,
		"content":       blocks,
		"stop_reason":   geminiStopReason(finishReason, sawTool),
		"stop_sequence": nil,
		"usage":         usagePayload,
	})
	return http.StatusOK, b
}
