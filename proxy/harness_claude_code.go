package main

// Claude Code harness adapter (shared): parses `claude -p --output-format json`
// envelopes returned from `apiary task`. Model calls made inside the child
// `apiary run -- -p ...` already pass through the proxy, so this adapter does
// not duplicate `served` events — it extracts the final text response and maps
// failure envelopes into standard refusal classes.

import (
	"encoding/json"
	"fmt"
	"strings"
)

type claudeCodeHarnessAdapter struct{}

func init() {
	registerHarnessAdapter(claudeCodeHarnessAdapter{})
}

func (claudeCodeHarnessAdapter) ID() string { return harnessClaudeCode }

type claudeCodeEnvelope struct {
	Type     string `json:"type"`
	Subtype  string `json:"subtype"`
	IsError  bool   `json:"is_error"`
	Result   string `json:"result"`
	Errors   []string `json:"errors"`
}

func (claudeCodeHarnessAdapter) ParseReport(req taskReportReq, _ classMemberPref, _ bool) harnessOutcome {
	var env claudeCodeEnvelope
	trimmed := strings.TrimSpace(req.Stdout)
	parsed := trimmed != "" && json.Unmarshal([]byte(trimmed), &env) == nil && (env.Type != "" || env.Result != "" || env.IsError)

	if req.Exit == 0 && (!parsed || !env.IsError) {
		resp := env.Result
		if !parsed {
			resp = trimmed
		}
		return harnessOutcome{response: resp}
	}

	detail := strings.TrimSpace(env.Result)
	if detail == "" && len(env.Errors) > 0 {
		detail = strings.Join(env.Errors, "; ")
	}
	if detail == "" {
		detail = strings.TrimSpace(req.StderrTail)
	}
	if detail == "" {
		detail = fmt.Sprintf("claude exited %d", req.Exit)
	}
	ref := classifyHarnessError(detail, req.StderrTail, "")
	return harnessOutcome{refusal: &ref, reason: detail}
}

// classifyHarnessError maps common CLI error strings into the proxy's refusal
// classes (50 §2.6): spent, throttled, wrong_member, degraded, invalid. A CLI
// that is not signed in is wrong_member, not sign_in: the sign-in is that
// machine's, and says nothing of the account's here.
func classifyHarnessError(detail, stderr, windowName string) refusal {
	low := strings.ToLower(detail + "\n" + stderr)
	switch {
	case strings.Contains(low, "class_unavailable") ||
		strings.Contains(low, "usage limit") ||
		strings.Contains(low, "quota") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "resource has been exhausted") ||
		strings.Contains(low, "out of extra usage") ||
		strings.Contains(low, "hit your limit"):
		r := refusal{class: refSpent, detail: detail}
		if windowName != "" {
			r.limits = []refLimit{{kind: limWindow, name: windowName}}
		}
		return r
	case strings.Contains(low, "429") ||
		strings.Contains(low, "rate limit") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "overloaded"):
		return refusal{class: refThrottled, detail: detail}
	case strings.Contains(low, "authentication") ||
		strings.Contains(low, "unauthorized") ||
		strings.Contains(low, "invalid api key") ||
		strings.Contains(low, "run /login") ||
		strings.Contains(low, "not logged in") ||
		strings.Contains(low, "not signed in"):
		return refusal{class: refWrongMember, detail: detail}
	case strings.Contains(low, "invalid") ||
		strings.Contains(low, "unknown flag") ||
		strings.Contains(low, "unknown option"):
		return refusal{class: refInvalid, detail: detail}
	default:
		return refusal{class: refDegraded, detail: detail}
	}
}
