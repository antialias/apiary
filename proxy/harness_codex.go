package main

// Codex CLI harness adapter (shared): parses `codex exec --json` NDJSON streams
// returned from `apiary task`, extracting the final agent message, token usage
// for `served` reporting, and rate-limit / quota refusals.

import (
	"encoding/json"
	"fmt"
	"strings"
)

type codexHarnessAdapter struct{}

func init() {
	registerHarnessAdapter(codexHarnessAdapter{})
}

func (codexHarnessAdapter) ID() string { return harnessCodex }

type codexJSONLine struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Error   *struct {
		Message string `json:"message"`
	} `json:"error"`
	Item *struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"item"`
	Usage *struct {
		InputTokens       int `json:"input_tokens"`
		CachedInputTokens int `json:"cached_input_tokens"`
		OutputTokens      int `json:"output_tokens"`
	} `json:"usage"`
}

func (codexHarnessAdapter) ParseReport(req taskReportReq, m classMemberPref, _ bool) harnessOutcome {
	var lastText string
	var lastErr string
	var tok *servedTokens

	for _, line := range strings.Split(req.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var ev codexJSONLine
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue
		}
		if ev.Item != nil && (ev.Item.Type == "agent_message" || ev.Item.Type == "assistant_message") && ev.Item.Text != "" {
			lastText = ev.Item.Text
		}
		if ev.Usage != nil {
			in := ev.Usage.InputTokens - ev.Usage.CachedInputTokens
			if in < 0 {
				in = ev.Usage.InputTokens
			}
			tok = &servedTokens{
				input:     intPtr(in),
				cacheRead: intPtr(ev.Usage.CachedInputTokens),
				output:    intPtr(ev.Usage.OutputTokens),
			}
		}
		if ev.Type == "error" || ev.Type == "turn.failed" {
			if ev.Error != nil && ev.Error.Message != "" {
				lastErr = ev.Error.Message
			} else if ev.Message != "" {
				lastErr = ev.Message
			}
		}
	}

	if req.Exit == 0 && lastErr == "" {
		if lastText == "" {
			lastText = strings.TrimSpace(req.Stdout)
		}
		return harnessOutcome{response: lastText, tokens: tok, model: m.Model}
	}

	detail := lastErr
	if detail == "" {
		detail = strings.TrimSpace(req.StderrTail)
	}
	if detail == "" {
		detail = fmt.Sprintf("codex exited %d", req.Exit)
	}
	ref := classifyHarnessError(detail, req.StderrTail, "seven_day")
	return harnessOutcome{tokens: tok, model: m.Model, refusal: &ref, reason: detail}
}
