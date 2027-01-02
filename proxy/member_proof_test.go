package main

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// armProof gives the lan tenant an empty record, and a health store for the
// producers, which are off without one.
func armProof(t *testing.T) *proofStore {
	t.Helper()
	armHealth(t, newHealthStore(defaultHealthCfg()))
	old := lan.proof
	lan.proof = loadProofStore("")
	t.Cleanup(func() { lan.proof = old })
	return lan.proof
}

func proofState(s *proofStore, id string) string {
	p, _ := s.of(id)
	return p.state()
}

// What counts for a member, what counts against it, and what says nothing.
func TestProofCountsOnlyTheMembersOwnOutcomes(t *testing.T) {
	head := func(r refusal) hopOutcome {
		return hopOutcome{phase: "head", final: true, evidence: evNone, refusal: r}
	}
	for _, tc := range []struct {
		name string
		out  hopOutcome
		want string
	}{
		{"an answer that came back whole", hopOutcome{final: true, evidence: evOK}, proofWorks},
		{"a 200 whose end is not known yet", hopOutcome{evidence: evOK}, proofUntried},
		{"the provider failing", hopOutcome{final: true, evidence: evDeg, cause: "http_5xx"}, proofFailed},
		{"a body of ours it refuses", head(refusal{class: refInvalid, moves: true, detail: "no such field"}), proofFailed},
		{"a refused sign-in", head(refusal{class: refSignIn}), proofFailed},
		{"a model it has not got", head(refusal{class: refWrongMember}), proofFailed},
		{"the client's own bad request", head(refusal{class: refInvalid}), proofUntried},
		{"the client's own shape", head(refusal{class: refWrongMember, code: codeClientShape}), proofUntried},
		{"a spent allowance", head(refusal{class: refSpent}), proofUntried},
		{"a throttle", head(refusal{class: refThrottled}), proofUntried},
		{"the client hanging up", hopOutcome{final: true, evidence: evNone, sig: sigCancelled}, proofUntried},
	} {
		s := loadProofStore("")
		s.note("m", tc.out)
		if got := proofState(s, "m"); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
	var off *proofStore
	off.note("m", hopOutcome{final: true, evidence: evOK})
	if _, kept := off.of("m"); kept {
		t.Error("with nothing recorded, a reader is told there is a record")
	}
}

// A failure stands until the next success, keeps when it last worked, and the
// record outlives a restart.
func TestProofFollowsTheLastRequestAcrossARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "health.ten.proof.json")
	s := loadProofStore(path)
	s.note("m", hopOutcome{final: true, evidence: evOK})
	s.note("m", hopOutcome{final: true, evidence: evDeg, cause: "http_5xx"})
	s = loadProofStore(path)
	p, _ := s.of("m")
	if p.state() != proofFailed || p.Why != "http_5xx" || p.LastOK.IsZero() {
		t.Fatalf("after a restart: %+v, want the failure and when it last worked", p)
	}
	s.note("m", hopOutcome{final: true, evidence: evOK})
	if p, _ = loadProofStore(path).of("m"); p.state() != proofWorks || p.Why != "" {
		t.Fatalf("after a success: %+v, want works", p)
	}
	if got := proofStatePath("/s/health.ten.json"); got != "/s/health.ten.proof.json" {
		t.Fatalf("path %q", got)
	}
}

// A chat class: each member's record is its own requests', the status page
// lists the ones never tried, and X-Switch-Member asks one member and no other.
func TestE2EProofOfAChatClass(t *testing.T) {
	h, restore := newE2EClassOn(t, "kimi/kimi-k3", 1.0)
	defer restore()
	s := armProof(t)

	rows := lan.proofStatus()
	if len(rows) < 2 || rows["kimi/kimi-k3"].State != proofUntried {
		t.Fatalf("status %+v, want every member, untried", rows)
	}
	readAll(t, h.postSess(t, "claude-frontier", "CLIENT", "sess-proof"))
	h.hostedHit(t)
	waitProof(t, s, "kimi/kimi-k3", proofWorks)

	h.kimi401.Store(true)
	resp := h.postMember(t, "kimi/kimi-k3")
	if b := readAll(t, resp); resp.StatusCode == http.StatusOK {
		t.Fatalf("the one member asked for refused, and the reply is %d %s", resp.StatusCode, b)
	}
	hit := h.hostedHit(t)
	if v := hit.header.Get(memberOnlyHeader); v != "" {
		t.Fatalf("%s: %q reached the provider", memberOnlyHeader, v)
	}
	select {
	case other := <-h.seen:
		t.Fatalf("another member was dialled: %+v", other)
	default:
	}
	waitProof(t, s, "kimi/kimi-k3", proofFailed)

	resp = h.postMember(t, "nobody/here")
	if b := string(readAll(t, resp)); resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(b, "kimi/kimi-k3") {
		t.Fatalf("a member the class has not got: %d %s, want a 503 naming the ones it has", resp.StatusCode, b)
	}
}

// postMember is postSess asking one member (X-Switch-Member).
func (env *e2eEnv) postMember(t *testing.T, member string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("POST", env.proxy.URL+"/v1/messages",
		strings.NewReader(`{"model":"claude-frontier","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer CLIENT")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-claude-code-session-id", "sess-proof-one")
	req.Header.Set(memberOnlyHeader, member)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitProof(t *testing.T, s *proofStore, id, want string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if got := proofState(s, id); got == want {
			return
		} else if time.Now().After(end) {
			t.Fatalf("%s: %s, want %s", id, got, want)
		}
	}
}
