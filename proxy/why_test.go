package main

// X-Switch-Why (why.go) on a class chat reply, on both wires: what served,
// where the session is bound and why, and each member above the one that
// served with why it is passed over now.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// whyClauses splits one X-Switch-Why value into its binding and its member
// clauses, by member id.
func whyClauses(t *testing.T, v string) (string, map[string]string) {
	t.Helper()
	if v == "" {
		t.Fatal("no X-Switch-Why on a class reply")
	}
	parts := strings.Split(v, "; ")
	members := map[string]string{}
	for _, p := range parts[1:] {
		id, rest, _ := strings.Cut(p, " ")
		members[id] = rest
	}
	return parts[0], members
}

// An ordinary reply: the first choice served, nothing is above it, and the
// binding says how it was bound.
func TestWhyChatFirstChoiceServed(t *testing.T) {
	h, restore := newE2EClass(t)
	defer restore()
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-1")
	defer resp.Body.Close()
	h.hit(t)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	head, members := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	if head != "served=lane:fable bound=lane:fable" || len(members) != 0 {
		t.Fatalf("X-Switch-Why %q, want the first choice alone", resp.Header.Get("X-Switch-Why"))
	}
}

// The stuck binding: the brain moved the session down when the first choice
// refused, the first choice admits again, and the session waits out the
// dwell before the return. The reply says the binding's history apart from
// the present: moved by a rebind then for credits, and the first choice now
// held only by the binding, until the return is due.
func TestWhyChatStuckBinding(t *testing.T) {
	h, restore := newE2EClassOn(t, "kimi/kimi-k3", 0.61)
	defer restore()
	since := float64(time.Now().Add(-5 * time.Minute).Unix())
	at := since + 900
	h.bindFacts.Store(map[string]any{
		"since": since, "last_switch": 0,
		"move":    map[string]any{"kind": "rebind", "from": "lane:fable", "then": "no:credits"},
		"refused": map[string]any{"lane:fable": since},
		"holds":   []any{map[string]any{"member": "lane:fable", "ends": "return", "at": at}},
	})
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-stuck")
	defer resp.Body.Close()
	h.hostedHit(t)
	v := resp.Header.Get("X-Switch-Why")
	t.Logf("X-Switch-Why: %s", v)
	head, members := whyClauses(t, v)
	wantHead := "served=kimi/kimi-k3 bound=kimi/kimi-k3 since=" + whyEpoch(since) +
		" moved=rebind from=lane:fable then=no:credits"
	if head != wantHead {
		t.Fatalf("binding %q, want %q", head, wantHead)
	}
	if got, want := members["lane:fable"], "now=bound ends=return until="+whyEpoch(at); got != want {
		t.Fatalf("lane:fable %q, want %q (in %q)", got, want, v)
	}
	if _, ok := members["gpt/gpt-5.6"]; !ok {
		t.Fatalf("gpt/gpt-5.6 is ranked above the served member and not named: %q", v)
	}
	for _, c := range []string{",", "\""} {
		if strings.Contains(v, c) {
			t.Fatalf("X-Switch-Why holds %q: %q", c, v)
		}
	}
}

// The OpenAI wire's reply carries the same value: the core chain's header,
// copied through the chat-completion renderer. The anthropic member above is
// one the wire never dials.
func TestWhyOpenAIWire(t *testing.T) {
	h, done := newE2EClass(t)
	defer done()
	resetWireBuckets()
	h.bindTo.Store("kimi/kimi-k3")
	h.bindFacts.Store(map[string]any{"move": map[string]any{"kind": "pin", "then": "pin"}})
	resp := wirePost(t, h.e2eEnv, fmt.Sprintf(wireChatReq, "claude-frontier"), "wire-why")
	body := wireBody(t, resp)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	head, members := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	if head != "served=kimi/kimi-k3 bound=kimi/kimi-k3 moved=pin then=pin" {
		t.Fatalf("binding %q", head)
	}
	if got := members["lane:fable"]; got != "now=cannot:request" {
		t.Fatalf("lane:fable %q, want cannot: an anthropic member is never dialled from this wire", got)
	}
}

// A member's error the walk does not walk on (here the request's own 400) is
// its answer: answered=, with the status, never served= nor refused=.
func TestWhyAnErrorIsAnswered(t *testing.T) {
	h, restore := newE2EClassOn(t, "kimi/kimi-k3", 0.61)
	defer restore()
	h.kimi400.Store(true)
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-400")
	defer resp.Body.Close()
	if resp.StatusCode < 400 {
		t.Fatalf("status %d, want kimi's error passed on", resp.StatusCode)
	}
	head, _ := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	want := "answered=kimi/kimi-k3 status=" + fmt.Sprint(resp.StatusCode) + " bound=kimi/kimi-k3"
	if head != want {
		t.Fatalf("binding %q, want %q", head, want)
	}
}

// Every member refuses (throttles, which make no unavailable reply): the last
// refusal goes out as it came, and the header says refused=.
func TestWhyEveryMemberRefused(t *testing.T) {
	h, restore := newE2EClass(t)
	defer restore()
	throttleWorld(h.e2eEnv, "frontier/lane:fable")
	h.deny.Store(true) // kimi throttles too; gpt has no target
	h.bindTo.Store("lane:fable")
	fetchPreferredSync()
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-refused")
	defer resp.Body.Close()
	if resp.StatusCode != 429 {
		t.Fatalf("status %d, want the last throttle passed on", resp.StatusCode)
	}
	head, _ := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	if !strings.HasPrefix(head, "refused=") || !strings.Contains(head, " status=429 ") {
		t.Fatalf("binding %q, want refused= with status 429", head)
	}
}

// The brain cannot be asked: the reply rides the cached binding, and says
// its facts are that old.
func TestWhyStaleBindingIsMarked(t *testing.T) {
	h, restore := newE2EClass(t)
	defer restore()
	h.postSess(t, "claude-frontier", "CLIENT", "sess-why-stale").Body.Close()
	h.hit(t)
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	oldBrain := brainBase
	brainBase = deadURL
	defer func() { brainBase = oldBrain }()
	oldFresh := bindFresh
	bindFresh = 0
	defer func() { bindFresh = oldFresh }()
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-stale")
	defer resp.Body.Close()
	h.hit(t)
	head, _ := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	if !strings.HasPrefix(head, "served=lane:fable bound=lane:fable stale=") || !strings.HasSuffix(head, "s") {
		t.Fatalf("binding %q, want the cached binding marked stale", head)
	}
}

// A hold whose time has passed is not repeated: no until= earlier than now.
func TestWhyNeverPrintsAPastHold(t *testing.T) {
	h, restore := newE2EClassOn(t, "kimi/kimi-k3", 0.61)
	defer restore()
	past := float64(time.Now().Add(-2 * time.Hour).Unix())
	h.bindFacts.Store(map[string]any{
		"holds": []any{map[string]any{"member": "lane:fable", "ends": "return", "at": past}},
	})
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-past")
	defer resp.Body.Close()
	h.hostedHit(t)
	_, members := whyClauses(t, resp.Header.Get("X-Switch-Why"))
	if got := members["lane:fable"]; got != "now=bound ends=return" {
		t.Fatalf("lane:fable %q, want the hold with no time", got)
	}
}

// /preferred down with a fresh bind: the binding is the brain's own, under
// its freshness, so it is not marked stale.
func TestWhyFreshBindIsNotStale(t *testing.T) {
	h, restore := newE2EClass(t)
	defer restore()
	lan.pref.mu.Lock()
	oldOK := lan.pref.ok
	lan.pref.ok = false
	lan.pref.mu.Unlock()
	defer func() { lan.pref.mu.Lock(); lan.pref.ok = oldOK; lan.pref.mu.Unlock() }()
	h.postSess(t, "claude-frontier", "CLIENT", "sess-why-fresh").Body.Close()
	h.hit(t)
	resp := h.postSess(t, "claude-frontier", "CLIENT", "sess-why-fresh")
	defer resp.Body.Close()
	h.hit(t)
	if v := resp.Header.Get("X-Switch-Why"); strings.Contains(v, "stale=") {
		t.Fatalf("X-Switch-Why %q: a bind under its freshness is not stale", v)
	}
}
