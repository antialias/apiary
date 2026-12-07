package main

// ---- X-Switch-Why: why a class-routed reply went where it did ----
//
// Every class-routed reply that a member answered carries one X-Switch-Why
// header: which member served, where the session is bound and why it was
// moved there, and, for each member ranked above the one that served (the
// class's priority order), why it was passed over NOW and what ends that.
// It states the present: a binding's history ("bound here since T, moved
// because then X") is kept apart from each member's reasons now ("now Y,
// until Z"), so a reason whose end has passed is never repeated as if it
// still held.
//
// Grammar (one value per served request; the image door joins one value per
// image with "," in `data` order, as X-Switch-Member; no value holds one):
//
//	value   = binding *( "; " member )
//	binding = ( "served=" id / ( "refused=" / "answered=" ) id " status=" code )
//	          [ " bound=" id ] [ " stale=" seconds "s" ] [ " pinned" ]
//	          [ " since=" time ] [ " moved=" kind [ " from=" id ] [ " then=" word ] ]
//	member  = id 1*( " now=" reason *( " " attr ) )
//	attr    = "until=" ( time | "unknown" | "until_paid" | "reading" )
//	        / "by=" ( "brain" | "record" )
//	        / "ends=" what
//
// A token never holds a space, a comma, a semicolon or a quote (whyTok), and
// a time is RFC 3339 in UTC, never one already past. The binding's first
// word names the member whose reply this is: `served` for a 2xx; `refused`
// with the status when every member refused (a refusal the walk walks on:
// spent, unpaid, not entitled, throttled, wrong member) and the last one's
// goes out as it came; `answered` with the status for any other error a
// member gave (a bad request, an auth failure, a degraded head ridden),
// which is neither a refusal nor a service. `stale` says the brain could not
// be asked, so the binding and its facts are the last it gave, that many
// seconds old (by the binding's own age past its 15 s freshness). `moved` is the brain's rule for the binding's
// last move (bind, pin, rebind, repay, return, allowance-back, forced,
// reserve, drift-up) and `then` its reason in one word at the time (no time:
// that is history). A member's reasons, each a `now=` with its attributes:
//
//	now=unconfigured          its provider is not configured on this proxy
//	now=no-key                the brain has no key for any account of its route
//	now=key-unknown           no key is in hand and the brain has not said
//	                          (the header never asks it)
//	now=no-account            the brain names no account for its route
//	now=cannot:<field>        it cannot serve this request: <field> of it, or
//	                          "request" for the request as a whole (an
//	                          anthropic member on the OpenAI wire)
//	now=no:<reason> until=… by=brain
//	                          its dial check is `no` on the brain's reading
//	now=no:<reason> until=… by=record ends=recheck|reading+recheck
//	                          a refusal this proxy recorded holds the account
//	                          out where the brain's reading alone would admit
//	                          it; until is the record's own end (`reading`:
//	                          the next reading of its limit sets it), and the
//	                          owner's re-check of the account ends it sooner,
//	                          as, for a refusal attributed to a limit, does a
//	                          newer reading that shows that limit open
//	now=throttled until=…     the account it would dial is throttled
//	now=health:<state>        its endpoint health is open or half_open
//	now=bound ends=<what> [until=…]
//	                          the session's binding holds it elsewhere; <what>
//	                          is the brain's: pin; return (the member is the
//	                          first choice, the session goes back at until,
//	                          or at the brain's next pass with none);
//	                          first-choice (the member refused and is not the
//	                          first choice yet: the return waits on the
//	                          member's own reasons, so no time);
//	                          allowance-back; owner; funding; drift-up (at
//	                          the next reset); unroutable (no account)
//	now=walked                it was the lead this request and did not serve
//	now=funding               it is paid and the walk took allowance first
//	now=ranked                the walk ranked it after the member that served

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// bindFacts is what the brain's /class-bind says of a session beside its
// member: when it was bound there, its last move, the members it sits below
// for a refusal, and what of the policy keeps it off each member above its
// own (the brain's _session_holds). A brain before them sends none: zero.
type bindFacts struct {
	Since      float64            `json:"since"`
	LastSwitch float64            `json:"last_switch"`
	Move       *bindMove          `json:"move"`
	Refused    map[string]float64 `json:"refused"`
	Holds      []bindHold         `json:"holds"`
}

type bindMove struct {
	Kind string `json:"kind"`
	From string `json:"from"`
	Then string `json:"then"`
}

type bindHold struct {
	Member string   `json:"member"`
	Ends   string   `json:"ends"`
	At     *float64 `json:"at"`
}

// bindFactsOf is the cached binding's facts for (class, session), and when
// the brain gave them.
func (tn *tenant) bindFactsOf(class, session string) (bindFacts, time.Time) {
	tn.bindMu.Lock()
	defer tn.bindMu.Unlock()
	b := tn.bindCache[bindKey(class, session)]
	return b.facts, b.fetchedAt
}

// memberKeyHeld is why a keyed wire's member has no key, from what this
// proxy holds alone: "" (an account has a key in hand, or the wire sends none
// of its own), "no-key" (the brain said it has none for every account), or
// "key-unknown" (no key in hand and the brain not yet asked, or not
// answering, for some account). It never asks the brain: memberKeyMissing
// does, and a reply's headers do not wait on it.
func (tn *tenant) memberKeyHeld(m classMemberPref) string {
	p := providerByName(m.Provider)
	if m.Kind != "provider" || p == nil {
		return ""
	}
	if _, ok := p.wire.(keyedWire); !ok {
		return ""
	}
	r, _, _, ok := tn.routeOf(m.Route)
	if !ok {
		return ""
	}
	out := "no-key"
	for _, a := range r.Accounts {
		held, known := tn.apiKeyHeld(a)
		if held {
			return ""
		}
		if !known {
			out = "key-unknown"
		}
	}
	return out
}

// whyTok makes s one header token: every character outside
// [A-Za-z0-9._:/@+-] becomes "_".
func whyTok(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		case strings.ContainsRune("._:/@+-", r):
			return r
		}
		return '_'
	}, s)
}

func whyTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func whyEpoch(s float64) string { return whyTime(time.Unix(0, int64(s*1e9))) }

// classWhy is the X-Switch-Why value for a class request a member's reply
// (status) answered, judged at now: the binding, then each member above the
// one that answered. It reads only what this proxy holds: no brain, no
// network.
func (tn *tenant) classWhy(cc *classRoute, status int, now time.Time) string {
	served := cc.served.snapshot().member
	f, fetched := tn.bindFactsOf(cc.class, cc.session)
	var parts []string
	switch {
	case status >= 200 && status <= 299:
		parts = []string{"served=" + whyTok(served)}
	case cc.refusedOut:
		// Every member refused (a refusal the walk walks on) and the last
		// one's goes out as it came.
		parts = []string{"refused=" + whyTok(served), fmt.Sprintf("status=%d", status)}
	default:
		// The member answered with an error the walk does not walk on (a
		// bad request, an auth failure, a degraded head ridden): its answer,
		// not a refusal and not a service.
		parts = []string{"answered=" + whyTok(served), fmt.Sprintf("status=%d", status)}
	}
	if cc.boundMember != "" {
		parts = append(parts, "bound="+whyTok(cc.boundMember))
	}
	if cc.bindStale && !fetched.IsZero() && now.Sub(fetched) >= bindFresh {
		// The brain could not be asked for a binding past its freshness:
		// the binding and its facts are the last it gave, this old. A bind
		// still fresh is not stale for /preferred being down.
		parts = append(parts, fmt.Sprintf("stale=%ds", int(now.Sub(fetched).Seconds())))
	}
	if cc.pinFact {
		parts = append(parts, "pinned")
	}
	if f.Since > 0 {
		parts = append(parts, "since="+whyEpoch(f.Since))
	}
	if mv := f.Move; mv != nil && mv.Kind != "" {
		parts = append(parts, "moved="+whyTok(mv.Kind))
		if mv.From != "" {
			parts = append(parts, "from="+whyTok(mv.From))
		}
		if mv.Then != "" {
			parts = append(parts, "then="+whyTok(mv.Then))
		}
	}
	out := []string{strings.Join(parts, " ")}
	idx := -1
	for i, m := range cc.members {
		if m.ID == served {
			idx = i
			break
		}
	}
	if idx <= 0 {
		return out[0]
	}
	holds := map[string]bindHold{}
	for _, h := range f.Holds {
		holds[h.Member] = h
	}
	servedCheck := dialCheck{}
	if sm, ok := memberByID(cc.members, served); ok {
		if best, ok, _ := tn.memberVerdict(sm, now); ok {
			servedCheck = best.check
		}
	}
	for _, m := range cc.members[:idx] {
		out = append(out, whyTok(m.ID)+" "+strings.Join(tn.whyMember(cc, m, holds, servedCheck, now), " "))
	}
	return strings.Join(out, "; ")
}

// whyMember is every reason m is passed over now, each a `now=` with its
// attributes (the grammar above).
func (tn *tenant) whyMember(cc *classRoute, m classMemberPref, holds map[string]bindHold, servedCheck dialCheck, now time.Time) []string {
	var out []string
	add := func(s string) { out = append(out, s) }
	switch {
	case m.Kind == "provider" && providerByName(m.Provider) == nil:
		add("now=unconfigured")
	default:
		if k := tn.memberKeyHeld(m); k != "" {
			add("now=" + k)
		}
	}
	if cs := cc.kind().canServe(m, cc.classReq); cs != nil {
		field := cs.Field
		if field == "" {
			field = "request"
		}
		add("now=cannot:" + whyTok(field))
	}
	best, ok, _ := tn.memberVerdict(m, now)
	switch {
	case !ok && best.account == "" && best.check.Basis == "unknown":
		add("now=no-account")
	case !ok:
		add(tn.whyNo(m, best, now))
	default:
		if best.throttled {
			add("now=throttled until=" + whyTime(tn.throttledUntil(best.account, now)))
		}
		if tn.health != nil {
			if st := tn.health.statesOf([]string{m.ID})[m.ID]; st == hsOpen || st == hsHalfOpen {
				add("now=health:" + whyTok(st))
			}
		}
	}
	// A class in priority order walks its members in that order on every
	// request: the binding names no lead there, so it holds nothing off.
	prio := inPriorityOrder(cc.members)
	if h, held := holds[m.ID]; held && !prio && m.ID != cc.boundMember {
		s := "now=bound ends=" + whyTok(h.Ends)
		if h.At != nil && *h.At > unixSeconds(now) {
			s += " until=" + whyEpoch(*h.At) // never a time already past
		}
		add(s)
	}
	if len(out) == 0 {
		switch {
		case m.ID == cc.boundMember || prio:
			add("now=walked")
		case best.check.paid() && servedCheck.included():
			add("now=funding")
		default:
			add("now=ranked")
		}
	}
	return out
}

// whyNo is a `no` check's reason now: its reason and until, and whether the
// brain's reading says it (by=brain) or a refusal this proxy recorded holds
// the account out where the reading alone would admit it (by=record, with
// the record's own end and what ends it sooner).
func (tn *tenant) whyNo(m classMemberPref, best acctPick, now time.Time) string {
	c := best.check
	reason := c.Reason
	if reason == "" {
		reason = "unknown"
	}
	if rec, ok := tn.recordHolds(m, best.account, now); ok {
		until := "reading"
		if rec.until.After(now) {
			until = whyTime(rec.until)
		}
		// Every record ends at the owner's re-check; an attributed one also
		// at a newer reading of its limit that shows it open.
		ends := "recheck"
		if rec.attributed {
			ends = "reading+recheck"
		}
		return "now=no:" + whyTok(reason) + " until=" + until + " by=record ends=" + ends
	}
	u := c.Until
	if u.known() && u.At <= unixSeconds(now) {
		// The reading named an end that has passed and has not been read
		// since: when it ends now is not known.
		u = checkUntil{Paid: u.Paid}
	}
	return "now=no:" + whyTok(reason) + " until=" + whyTok(u.String()) + " by=brain"
}

// recordHolds is the refusal record that holds account out of m's route now:
// the check on the brain's reading alone (no record applied) admits it, and
// a live closing record on the account ends last of those that hold
// (spentRecordOf). false when the reading alone says `no`, or for no account.
func (tn *tenant) recordHolds(m classMemberPref, account string, now time.Time) (refusalRecord, bool) {
	if account == "" {
		return refusalRecord{}, false
	}
	r, pots, _, ok := tn.routeOf(m.Route)
	if !ok {
		return refusalRecord{}, false
	}
	st := tn.standingRead(account, now)
	if st == nil {
		return refusalRecord{}, false
	}
	c := evalDialCheck(r.routePolicy, account, st, pots, tn.ledgerView(unixSeconds(now)), tn.staleMax(), unixSeconds(now), m.req)
	if c.no() {
		return refusalRecord{}, false
	}
	return tn.spentRecordOf(account, now)
}

// announceBindMove logs a brain re-point of one session as this proxy saw
// it, in the present: when and by which rule the brain moved it and its
// reason then, apart from what the member it left reads now. A brain that
// sends no move gets its own words, marked as said then.
func (tn *tenant) announceBindMove(class, session, from, to, reason string, f bindFacts) {
	then := "brain said then: " + reason
	if mv := f.Move; mv != nil && mv.Kind != "" {
		then = "moved by " + mv.Kind
		if mv.Then != "" {
			then += ", then " + mv.Then
		}
		if f.Since > 0 {
			then += " at " + whyEpoch(f.Since)
		}
	}
	now := "now " + from + " " + tn.memberNow(class, from)
	tn.announceClassSwitch(class, session, from, to, then+"; "+now)
}

// memberNow is one member's check as this proxy reads it now, for a log
// line: its best account's check, or the `no` with where it comes from.
func (tn *tenant) memberNow(class, id string) string {
	tn.pref.mu.RLock()
	members := tn.pref.classes[class].Members
	tn.pref.mu.RUnlock()
	m, ok := memberByID(members, id)
	if !ok {
		return "is not a member"
	}
	now := nowFn()
	best, admits, _ := tn.memberVerdict(m, now)
	if admits {
		return "admits: " + best.check.String()
	}
	return strings.TrimPrefix(tn.whyNo(m, best, now), "now=")
}

// stampWhy sets X-Switch-Why on a reply (status) cc's request got from a
// member.
func (tn *tenant) stampWhy(h http.Header, status int, cc *classRoute) {
	if cc == nil || cc.served == nil || cc.unavail != nil || cc.healthExhaust {
		return
	}
	h.Set("X-Switch-Why", tn.classWhy(cc, status, nowFn()))
}
