package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestReadAccountPin(t *testing.T) {
	cases := []struct {
		name    string
		vals    []string
		set     bool
		account string
		bad     bool
	}{
		{"absent", nil, false, "", false},
		{"named", []string{"user@example.com"}, true, "user@example.com", false},
		{"trimmed", []string{"  user@example.com "}, true, "user@example.com", false},
		{"blank", []string{"  "}, true, "", true},
		{"two", []string{"a@example.com", "b@example.com"}, true, "", true},
		{"inner space", []string{"user @example.com"}, true, "", true},
		{"control", []string{"user\x01@example.com"}, true, "", true},
		{"too long", []string{strings.Repeat("a", accountPinMax+1)}, true, "", true},
	}
	for _, c := range cases {
		h := http.Header{}
		for _, v := range c.vals {
			h.Add(accountPinHeader, v)
		}
		p := readAccountPin(h)
		if p.set != c.set || p.account != c.account || (p.bad != "") != c.bad {
			t.Errorf("%s: readAccountPin = %+v, want set=%v account=%q bad=%v", c.name, p, c.set, c.account, c.bad)
		}
	}
}

// pinPost sends one /v1/messages (or path) for model on session, pinning
// account when pin is non-nil.
func pinPost(t *testing.T, env *e2eEnv, path, model, session string, pin *string) *http.Response {
	t.Helper()
	body := fmt.Sprintf(`{"model":%q,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`, model)
	req, _ := http.NewRequest("POST", env.proxy.URL+path, bytes.NewReader([]byte(body)))
	req.Header.Set("Authorization", "Bearer CLIENT")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-beta", "oauth-2025-04-20")
	if session != "" {
		req.Header.Set("x-claude-code-session-id", session)
	}
	if pin != nil {
		req.Header.Set(accountPinHeader, *pin)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	return resp
}

func pinOf(a string) *string { return &a }

// wantPinRefused reads resp as the pin's typed 503 and checks that nothing
// reached the Anthropic upstream.
func wantPinRefused(t *testing.T, env *e2eEnv, resp *http.Response, mention string) {
	t.Helper()
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body %s", resp.StatusCode, b)
	}
	if got := resp.Header.Get("X-Switch-Refusal"); got != refAccountPinned {
		t.Fatalf("X-Switch-Refusal = %q, want %s", got, refAccountPinned)
	}
	if got := resp.Header.Get("x-should-retry"); got != "false" {
		t.Fatalf("x-should-retry = %q, want false", got)
	}
	var env503 struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(b, &env503); err != nil || env503.Type != "error" || env503.Error.Type != "api_error" {
		t.Fatalf("body is not an Anthropic error envelope: %s", b)
	}
	if !strings.Contains(env503.Error.Message, refAccountPinned) || !strings.Contains(env503.Error.Message, mention) {
		t.Fatalf("message %q must name %s and %q", env503.Error.Message, refAccountPinned, mention)
	}
	select {
	case h := <-env.seen:
		t.Fatalf("a refused pin reached the upstream on %q", h.auth)
	default:
	}
}

// A pinned lane hop rides the named account, not the lane's incumbent; the
// header never reaches the upstream, the lane does not move, and the turn
// event says the account was pinned.
func TestE2EAccountPinLaneUsesNamedAccount(t *testing.T) {
	tapTest(t)
	env, restore := newE2E(t)
	defer restore()
	drain := tapListen(t)

	// haiku's incumbent is native: pin the other account.
	resp := pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "sess-pin-lane", pinOf(other))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	hit := env.hit(t)
	if hit.auth != "Bearer "+e2eToken(other) {
		t.Fatalf("pinned hop rode %q, want %s's bearer", hit.auth, other)
	}
	if got := hit.hdr.Values(accountPinHeader); len(got) != 0 {
		t.Fatalf("%s reached the upstream: %q", accountPinHeader, got)
	}
	ev := tapOnly(t, drain())
	if !ev.AccountPinned || ev.Account != other || ev.State != "ROUTED" {
		t.Fatalf("turn account_pinned/account/state = %v/%q/%q, want true/%s/ROUTED", ev.AccountPinned, ev.Account, ev.State, other)
	}

	// The lane stayed where it was: the next unpinned request rides the
	// incumbent, its turn carries no account_pinned, and no switchover was told.
	resp = pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "sess-unpinned", nil)
	resp.Body.Close()
	if h := env.hit(t); h.auth != "Bearer "+e2eToken(native) {
		t.Fatalf("unpinned hop rode %q, want the incumbent %s", h.auth, native)
	}
	var raw []byte
	for _, f := range drain() {
		if f.kind == "turn" {
			raw = f.raw
		}
	}
	if raw == nil || bytes.Contains(raw, []byte(`"account_pinned"`)) {
		t.Fatalf("unpinned turn must omit account_pinned: %s", raw)
	}
	env.moves.none(t)
}

// The pin overrides the incumbent read in the other direction too: pinning the
// incumbent itself is served there.
func TestE2EAccountPinIncumbent(t *testing.T) {
	env, restore := newE2E(t)
	defer restore()
	resp := pinPost(t, env, "/v1/messages", "claude-fable-5", "", pinOf(other))
	resp.Body.Close()
	if h := env.hit(t); resp.StatusCode != 200 || h.auth != "Bearer "+e2eToken(other) {
		t.Fatalf("status %d auth %q, want 200 on %s", resp.StatusCode, h.auth, other)
	}
}

// An account the tenant does not hold, and a header naming nothing usable,
// each get the typed 503: nothing is dialled, no other account serves.
func TestE2EAccountPinUnknownRefused(t *testing.T) {
	tapTest(t)
	env, restore := newE2E(t)
	defer restore()
	drain := tapListen(t)

	resp := pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "sess-pin-unknown", pinOf("nobody@example.com"))
	wantPinRefused(t, env, resp, "is not an account of this tenant")
	ev := tapOnly(t, drain())
	if !ev.AccountPinned || ev.State != "REFUSED" || ev.Account != "" {
		t.Fatalf("refused pin's turn account_pinned/state/account = %v/%q/%q, want true/REFUSED/empty", ev.AccountPinned, ev.State, ev.Account)
	}

	resp = pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf("   "))
	wantPinRefused(t, env, resp, "names no account")

	// The inject file's label is never an account a request can name.
	resp = pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf("manual:abcd1234"))
	wantPinRefused(t, env, resp, "is not an account of this tenant")
}

// A quota-cooling account (its check is no) and one with no credential to
// give each get the typed 503, never the incumbent.
func TestE2EAccountPinUnusableRefused(t *testing.T) {
	env, restore := newE2E(t)
	defer restore()

	seedSpent(other, "seven_day", 429, "weekly limit", time.Now().Add(6*time.Hour))
	resp := pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf(other))
	wantPinRefused(t, env, resp, "may not be dialled")

	// count_tokens asks entitlement only: the same cooling pin answers it.
	resp = pinPost(t, env, "/v1/messages/count_tokens", "claude-haiku-4-5", "", pinOf(other))
	resp.Body.Close()
	if h := env.hit(t); resp.StatusCode != 200 || h.auth != "Bearer "+e2eToken(other) {
		t.Fatalf("count_tokens on a cooling pin: status %d auth %q, want 200 on %s", resp.StatusCode, h.auth, other)
	}

	// No credential: the brain will not dispense one and none is cached.
	env.tokDeny.Store(native)
	lan.tokMu.Lock()
	delete(lan.tokens, native)
	lan.tokMu.Unlock()
	resp = pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf(native))
	wantPinRefused(t, env, resp, "has no usable credential")
}

// An upstream 429 on the pinned account is the reply, as it came: no swap to
// the other account, and the refusal is recorded on the pinned one.
func TestE2EAccountPin429PassesThrough(t *testing.T) {
	env, restore := newE2E(t)
	defer restore()

	const errBody = `{"type":"error","error":{"type":"rate_limit_error","message":"You have exceeded your weekly usage limit."}}`
	env.body429.Store(errBody)
	env.deny429.Store(e2eToken(other))

	resp := pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf(other))
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 429 || string(b) != errBody {
		t.Fatalf("client got %d %s, want the upstream's 429 as it came", resp.StatusCode, b)
	}
	if h := env.hit(t); h.auth != "Bearer "+e2eToken(other) {
		t.Fatalf("pinned hop rode %q, want %s", h.auth, other)
	}
	select {
	case h := <-env.seen:
		t.Fatalf("a pinned 429 was retried on %q", h.auth)
	case <-time.After(100 * time.Millisecond):
	}
	if got := recordsOn(other); len(got) != 1 {
		t.Fatalf("records on %s = %v, want the refusal recorded", other, got)
	}
	env.moves.none(t)
}

// A paid check is refused: unpinned routing ranks every included account
// before a paid one, so a pin never spends money routing would not. The same
// fixture serves an included pin.
func TestE2EAccountPinNeverPays(t *testing.T) {
	env, restore := newE2E(t)
	defer restore()
	env.spentWithCredits(other, "anthropic")
	env.payFrom(laneRouteID("haiku"), other+"/credits")
	fetchPreferredSync()
	if c, _ := lan.routeCheck(laneRouteID("haiku"), other, "", nowFn()); !c.paid() {
		t.Fatalf("fixture: lane:haiku check on %s = %s, want paid", other, c)
	}
	if c, _ := lan.routeCheck(laneRouteID("haiku"), native, "", nowFn()); !c.included() {
		t.Fatalf("fixture: lane:haiku check on %s = %s, want included", native, c)
	}

	resp := pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf(other))
	wantPinRefused(t, env, resp, "would draw paid usage")

	resp = pinPost(t, env, "/v1/messages", "claude-haiku-4-5", "", pinOf(native))
	resp.Body.Close()
	if h := env.hit(t); resp.StatusCode != 200 || h.auth != "Bearer "+e2eToken(native) {
		t.Fatalf("included pin: status %d auth %q, want 200 on %s", resp.StatusCode, h.auth, native)
	}
	env.moves.none(t)
}

// A pin on a workload-class route is refused before routing starts: nothing
// binds or is dialled, the member's recovery probe token is not taken, no
// health sample is recorded and nothing moves. The turn names no account.
func TestE2EAccountPinClassRouteRefused(t *testing.T) {
	tapTest(t)
	c := testClock(t)
	h, restore := newE2EClass(t)
	defer restore()
	hs := newHealthStore(defaultHealthCfg())
	armHealth(t, hs)
	armEnforce(t)
	halfOpenK(t, hs, c, "lane:fable") // an unpinned request would take its probe
	members := []string{"lane:fable", "gpt/gpt-5.6", "kimi/kimi-k3"}
	rings := map[string]int{}
	for _, m := range members {
		rings[m] = ringLen(hs, m)
	}
	drain := tapListen(t)

	resp := pinPost(t, h.e2eEnv, "/v1/messages", "claude-frontier", "sess-pin-class", pinOf(native))
	wantPinRefused(t, h.e2eEnv, resp, "an account pin applies to model routes only")
	select {
	case hit := <-h.hosted:
		t.Fatalf("a refused class pin reached a provider: %+v", hit)
	default:
	}
	h.noCodexLeak(t)
	if n := h.bindCalls.Load(); n != 0 {
		t.Fatalf("bind calls = %d, want none", n)
	}
	if !snap(t, hs, "lane:fable").probeTok {
		t.Fatal("a refused class pin took lane:fable's probe token")
	}
	for _, m := range members {
		if n := ringLen(hs, m); n != rings[m] {
			t.Fatalf("%s's health ring %d -> %d: a refused pin recorded a sample", m, rings[m], n)
		}
	}
	h.moves.none(t)
	ev := tapOnly(t, drain())
	if !ev.AccountPinned || ev.State != "REFUSED" || ev.Account != "" {
		t.Fatalf("turn account_pinned/state/account = %v/%q/%q, want true/REFUSED/empty", ev.AccountPinned, ev.State, ev.Account)
	}
}
