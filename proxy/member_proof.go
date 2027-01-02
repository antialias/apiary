package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// What each class member's last real request did. A dial check says that
// nothing forbids a member: its allowance is open and its account signed in.
// It does not say that the member works. A new provider whose every call is
// refused, for a field this proxy gets wrong, passes the check for as long as
// nobody looks. So a member counts as working once a real request has come
// back whole, and stops counting when one fails through no fault of the
// caller's, until the next that works.
//
// The record changes nothing about routing: a member never tried is dialled in
// its turn like any other, and one that fails is moved on from. It is what the
// model list and the status page say.
//
// X-Switch-Member on a class request asks one member, and no other, so a new
// one can be tried on purpose (README "A new provider").

// memberOnlyHeader, on a request, names the one member of its class that may
// serve it. Never sent upstream. (On an image reply the same header names the
// member that drew each image.)
const memberOnlyHeader = "X-Switch-Member"

// memberProof is one member's record. Neither time set: never tried.
type memberProof struct {
	LastOK   time.Time `json:"last_ok,omitzero"`
	FailedAt time.Time `json:"failed_at,omitzero"` // the last request failed; a success clears it
	Why      string    `json:"why,omitempty"`
}

const (
	proofWorks   = "works"   // its last real request came back whole
	proofFailed  = "failed"  // its last real request failed
	proofUntried = "untried" // no real request has ended on it here
)

func (p memberProof) state() string {
	switch {
	case !p.FailedAt.IsZero():
		return proofFailed
	case !p.LastOK.IsZero():
		return proofWorks
	}
	return proofUntried
}

// proofSaveEvery bounds how stale a working member's saved last_ok may be: a
// change of state is saved at once, a repeat success at most this often.
const proofSaveEvery = time.Hour

// proofStore is a tenant's records, by member ID. A nil store (the health axis
// is off, so nothing reads how a request ended) records nothing.
type proofStore struct {
	mu      sync.Mutex
	path    string // "" keeps nothing across a restart
	members map[string]memberProof
	saved   map[string]time.Time
}

// loadProofStore reads the last saved records; an absent file is a first boot.
func loadProofStore(path string) *proofStore {
	s := &proofStore{path: path, members: map[string]memberProof{}, saved: map[string]time.Time{}}
	if path == "" {
		return s
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("member proof: cannot read %s: %v — starting empty", path, err)
		}
		return s
	}
	var m map[string]memberProof
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Printf("member proof: bad JSON in %s: %v — starting empty", path, err)
		return s
	}
	for id, p := range m {
		s.members[id], s.saved[id] = p, p.LastOK
	}
	return s
}

// proofStatePath is the records' file, beside the tenant's health snapshot.
func proofStatePath(healthPath string) string {
	if healthPath == "" {
		return ""
	}
	ext := filepath.Ext(healthPath)
	return strings.TrimSuffix(healthPath, ext) + ".proof" + ext
}

// note records how a real request ended on member id. Only an outcome that
// says something about the member counts: an answer that came back whole; a
// failure of the provider's; or a refusal the request moves on from that is
// neither a limit (the dial check and its records say that) nor the client's.
func (s *proofStore) note(id string, out hopOutcome) {
	if s == nil || id == "" || !out.final {
		return
	}
	ok := out.evidence == evOK
	if !ok && out.evidence != evDeg && !out.refusal.faultsMember() {
		return
	}
	now := nowFn().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.members[id]
	was := p.state()
	if ok {
		p = memberProof{LastOK: now}
	} else {
		p.FailedAt, p.Why = now, out.refusal.detail
		if p.Why == "" {
			p.Why = out.cause
		}
	}
	s.members[id] = p
	if p.state() == was && (!ok || now.Sub(s.saved[id]) < proofSaveEvery) {
		return
	}
	if p.state() != was {
		log.Printf("member proof: %s %s → %s %s", id, was, p.state(), p.Why)
	}
	s.saveLocked()
	s.saved[id] = now
}

// faultsMember says whether a refusal counts against the member that gave it.
func (r refusal) faultsMember() bool {
	switch r.class {
	case refInvalid, refSignIn, refWrongMember:
		return r.walks() && r.code != codeClientShape
	}
	return false
}

func (s *proofStore) saveLocked() {
	if s.path == "" {
		return
	}
	buf, err := json.MarshalIndent(s.members, "", "  ")
	if err == nil {
		err = os.MkdirAll(filepath.Dir(s.path), 0o700)
	}
	tmp := s.path + ".tmp"
	if err == nil {
		err = os.WriteFile(tmp, buf, 0o600)
	}
	if err == nil {
		err = os.Rename(tmp, s.path)
	}
	if err != nil {
		log.Printf("member proof: cannot save: %v", err)
	}
}

// of is member id's record; kept is false when nothing is recorded here at
// all, so no reader takes that for a member never tried.
func (s *proofStore) of(id string) (p memberProof, kept bool) {
	if s == nil {
		return memberProof{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.members[id], true
}

// proofRow is a record as the status page and the model list show it.
type proofRow struct {
	State string `json:"state"` // works | failed | untried
	memberProof
}

// proofStatus is the record of every member of the tenant's chat and image
// classes, the never tried among them. A task class's members are harnesses
// this proxy does not dial.
func (tn *tenant) proofStatus() map[string]proofRow {
	if tn.proof == nil {
		return nil
	}
	tn.classRowsMu.RLock()
	var classes []string
	for i := range tn.classRows {
		if tn.classRows[i].Modality != modalityTask {
			classes = append(classes, tn.classRows[i].Class)
		}
	}
	tn.classRowsMu.RUnlock()
	out := map[string]proofRow{}
	tn.pref.mu.RLock()
	for _, c := range classes {
		for _, m := range tn.pref.classes[c].Members {
			out[m.ID] = proofRow{}
		}
	}
	tn.pref.mu.RUnlock()
	for id := range out {
		p, _ := tn.proof.of(id)
		out[id] = proofRow{State: p.state(), memberProof: p}
	}
	return out
}

// ---- one member, asked for by name ----

type memberOnlyKey struct{}

// withMemberOnly takes the header off h, so no route forwards it, and keeps
// its value on the request's context.
func withMemberOnly(ctx context.Context, h http.Header) context.Context {
	id := strings.TrimSpace(h.Get(memberOnlyHeader))
	h.Del(memberOnlyHeader)
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, memberOnlyKey{}, id)
}

func memberOnlyFrom(ctx context.Context) string {
	id, _ := ctx.Value(memberOnlyKey{}).(string)
	return id
}

// onlyAsked is members, or the one of them the request names. why: it names
// one the class has not got. The member's checks and the class's pay rules
// hold as ever: the header chooses who may serve, never whether to pay.
func onlyAsked(ctx context.Context, class string, members []classMemberPref) (only []classMemberPref, why string) {
	id := memberOnlyFrom(ctx)
	if id == "" {
		return members, ""
	}
	if m, ok := memberByID(members, id); ok {
		return []classMemberPref{m}, ""
	}
	ids := make([]string, 0, len(members))
	for _, m := range members {
		ids = append(ids, m.ID)
	}
	sort.Strings(ids)
	return nil, "the " + memberOnlyHeader + " header names " + quoteHeader(id) + ", which class " + class +
		" does not have (it has " + strings.Join(ids, ", ") + ")"
}

// quoteHeader is a header value made safe to repeat: bounded, on one line.
func quoteHeader(v string) string {
	if len(v) > 80 {
		v = v[:80] + "…"
	}
	return `"` + strings.Map(func(r rune) rune {
		if r < ' ' || r == '"' || r == 0x7f {
			return '?'
		}
		return r
	}, v) + `"`
}
