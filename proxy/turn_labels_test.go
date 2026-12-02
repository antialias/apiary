package main

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestCCEntrypoint(t *testing.T) {
	for _, c := range []struct{ first, want string }{
		{"x-anthropic-billing-header: cc_version=2.1.334.7ef; cc_entrypoint=cli;", "cli"},
		{"x-anthropic-billing-header: cc_version=2.1.334.7ef; cc_entrypoint=sdk-cli;", "sdk-cli"},
		{"x-anthropic-billing-header: cc_version=2.1.322; cc_entrypoint=cli; cc_turn_index=1;", "cli"},
		{"x-anthropic-billing-header: cc_entrypoint=sdk-ts", "sdk-ts"},
		{"", ""},
		{"You are Claude Code.", ""},
		{"note: cc_entrypoint=cli;", ""}, // not a billing header
		{"x-anthropic-billing-header: cc_version=2.1.334;", ""},    // no entrypoint
		{"x-anthropic-billing-header: cc_entrypoint=SDK CLI;", ""}, // not a slug
		{"x-anthropic-billing-header: cc_entrypoint=-cli;", ""},    // leading dash
		{"x-anthropic-billing-header: cc_entrypoint=;", ""},        // empty
		{"x-anthropic-billing-header: cc_entrypoint=cli\"x;", ""},  // quote
		{"x-anthropic-billing-header: cc_entrypoint=" + strings.Repeat("a", 33) + ";", ""},
		{"x-anthropic-billing-header: cc_entrypoint=" + strings.Repeat("a", 32) + ";", strings.Repeat("a", 32)},
	} {
		if got := ccEntrypoint(c.first); got != c.want {
			t.Errorf("ccEntrypoint(%q) = %q, want %q", c.first, got, c.want)
		}
	}
}

func TestServiceLabel(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"nightly-digest", "nightly-digest"},
		{"  Nightly-Digest ", "nightly-digest"},
		{"svc2", "svc2"},
		{"", ""},
		{"two words", ""},
		{"-lead", ""},
		{"under_score", ""},
		{"ünïcode", ""},
		{strings.Repeat("s", 33), ""},
	} {
		h := http.Header{}
		if c.in != "" {
			h.Set("x-apiary-service", c.in)
		}
		if got := serviceLabel(h); got != c.want {
			t.Errorf("serviceLabel(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// labelPost sends one base-URL /v1/messages with an optional billing header
// first in system and an optional X-Apiary-Service.
func labelPost(t *testing.T, env *e2eEnv, session, billing, service string) {
	t.Helper()
	system := `"you are a test"`
	if billing != "" {
		system = fmt.Sprintf(`[{"type":"text","text":%q},{"type":"text","text":"You are Claude Code."}]`, billing)
	}
	body := fmt.Sprintf(`{"model":"claude-haiku-4-5","max_tokens":16,"system":%s,"messages":[{"role":"user","content":"hi"}]}`, system)
	req, _ := http.NewRequest("POST", env.proxy.URL+"/v1/messages", bytes.NewReader([]byte(body)))
	req.Header.Set("Authorization", "Bearer "+clientSecret)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-beta", "oauth-2025-04-20")
	req.Header.Set("x-claude-code-session-id", session)
	if service != "" {
		req.Header.Set("X-Apiary-Service", service)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

// A `claude -p` run that names its service: the turn carries both labels, and
// the service header never reaches the upstream.
func TestTurnCarriesEntrypointAndService(t *testing.T) {
	tapTest(t)
	env, restore := newE2E(t)
	defer restore()
	drain := tapListen(t)

	labelPost(t, env, "sess-labels-sdk",
		"x-anthropic-billing-header: cc_version=2.1.334.7ef; cc_entrypoint=sdk-cli;", " Nightly-Digest ")
	hit := env.hit(t)
	if got := hit.hdr.Values(apiaryServiceHeader); len(got) != 0 {
		t.Fatalf("%s reached the upstream: %q", apiaryServiceHeader, got)
	}
	ev := tapOnly(t, drain())
	if ev.Entrypoint != "sdk-cli" || ev.Service != "nightly-digest" {
		t.Fatalf("turn entrypoint/service = %q/%q, want sdk-cli/nightly-digest", ev.Entrypoint, ev.Service)
	}

	labelPost(t, env, "sess-labels-cli",
		"x-anthropic-billing-header: cc_version=2.1.334.7ef; cc_entrypoint=cli;", "")
	env.hit(t)
	if ev := tapOnly(t, drain()); ev.Entrypoint != "cli" || ev.Service != "" {
		t.Fatalf("turn entrypoint/service = %q/%q, want cli/none", ev.Entrypoint, ev.Service)
	}
}

// No billing header and an unusable service: neither key is in the event.
func TestTurnOmitsAbsentLabels(t *testing.T) {
	tapTest(t)
	env, restore := newE2E(t)
	defer restore()
	drain := tapListen(t)

	labelPost(t, env, "sess-labels-none", "", "not a slug")
	if got := env.hit(t).hdr.Values(apiaryServiceHeader); len(got) != 0 {
		t.Fatalf("%s reached the upstream: %q", apiaryServiceHeader, got)
	}
	var raw []byte
	for _, f := range drain() {
		if f.kind == "turn" {
			raw = f.raw
		}
	}
	if raw == nil {
		t.Fatal("no turn event")
	}
	if bytes.Contains(raw, []byte(`"entrypoint"`)) || bytes.Contains(raw, []byte(`"service"`)) {
		t.Fatalf("a turn without labels grew entrypoint/service keys:\n%s", raw)
	}
}
