package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// An account pin: a /v1/messages request on a model route (a concrete model
// id) that names, in the X-Switch-Account request header, which of its
// tenant's accounts serves it. A tool that has to reach one account on purpose
// (a probe of each account and model, say) sets it; nothing global moves, so
// every other session keeps its route and the lane keeps its incumbent.
//
// The pin is absolute. The named account's credential is dialled on the
// lane's route and the incumbent is never read. A pin that cannot be honoured
// is refused with a typed 503 that names the pin, and no other account serves
// the request: an account that is not the tenant's, one the route does not
// list, one with no usable credential, one whose dial check says no, and one
// whose check would draw paid usage — a pin chooses which account serves,
// never whether to pay. A pin on a workload-class route is refused the same
// way: the pin applies to model routes only. An upstream refusal on the pinned
// account (a 429 included) is recorded on that account as any refusal is, and
// goes back to the client as it came: no account swap.
//
// The header is the proxy's alone: requestHandler takes it off the request
// before anything is forwarded, and the HTTPS-proxy pass-through drops it too
// (that path routes nothing, so it cannot honour a pin), so no provider ever
// sees it. The turn event carries account_pinned so a consumer can tell pinned
// traffic from routed traffic.

// accountPinHeader names the account a request pins. Request-only, never sent
// upstream.
const accountPinHeader = "X-Switch-Account"

// refAccountPinned is the typed refusal of a pin that cannot be honoured: the
// X-Switch-Refusal header's value and the first words of the message.
const refAccountPinned = "account_pinned_unavailable"

// accountPinMax bounds an account name the pin may carry.
const accountPinMax = 128

// accountPin is what a request's X-Switch-Account says. set: the header was
// present. account: the name it gives, when usable; bad: why it is not.
type accountPin struct {
	set     bool
	account string
	bad     string
}

// readAccountPin reads the pin off h. A header that is present but unusable is
// still a pin, one that cannot be honoured: it is refused, never ignored.
func readAccountPin(h http.Header) accountPin {
	vals := h.Values(accountPinHeader)
	if len(vals) == 0 {
		return accountPin{}
	}
	if len(vals) > 1 {
		return accountPin{set: true, bad: "names more than one account"}
	}
	a := strings.TrimSpace(vals[0])
	switch {
	case a == "":
		return accountPin{set: true, bad: "names no account"}
	case len(a) > accountPinMax:
		return accountPin{set: true, bad: "is longer than an account name may be"}
	}
	for i := 0; i < len(a); i++ {
		if c := a[i]; c <= ' ' || c == 0x7f {
			return accountPin{set: true, bad: "is not an account name"}
		}
	}
	return accountPin{set: true, account: a}
}

type accountPinKeyT struct{}

func withAccountPin(ctx context.Context, p accountPin) context.Context {
	return context.WithValue(ctx, accountPinKeyT{}, p)
}

// accountPinFrom is the request's pin, carried on its context; the zero pin
// when it named none.
func accountPinFrom(ctx context.Context) accountPin {
	if ctx == nil {
		return accountPin{}
	}
	p, _ := ctx.Value(accountPinKeyT{}).(accountPin)
	return p
}

// pinOnClassRoute is why a pin on a workload-class route is refused.
const pinOnClassRoute = "cannot serve a workload class: an account pin applies to model routes only"

// pinnedDial is the dial a pinned request makes on routeID (the bare lane's
// route): the pinned account's credential and its
// check, and why the pin cannot be honoured ("" when it can). Nothing else is
// ranked or read: the route's incumbent and its other accounts play no part.
//
// entitlementOnly is count_tokens (§2.2 row 20): it is free, so the account's
// check does not hold it out, as for any count_tokens dial. Any other dial is
// made only on an included check.
func (tn *tenant) pinnedDial(routeID, model string, pin accountPin, entitlementOnly bool) (laneDecision, string) {
	if pin.bad != "" {
		return laneDecision{}, "the " + accountPinHeader + " header " + pin.bad
	}
	a := pin.account
	// The credential boundary first, as for every dial: an account the
	// tenant's document does not list is not the tenant's to name, and the
	// refusal does not say whether anyone else holds it. The operator's
	// inject file is never an account a request can name.
	act, kind, err := tn.actuatorFor(a)
	if err != nil || strings.HasPrefix(a, "manual:") {
		return laneDecision{}, "is not an account of this tenant"
	}
	if _, _, _, known := tn.routeOf(routeID); !known {
		return laneDecision{}, "cannot serve this request: no route " + routeID + " has been published"
	}
	if !containsStr(tn.routeAccounts(routeID), a) {
		return laneDecision{}, "does not back route " + routeID
	}
	if act == nil {
		return laneDecision{}, "is of kind " + kind + ", which this build has no actuator for"
	}
	tn.pref.mu.RLock()
	ok := tn.pref.ok
	tn.pref.mu.RUnlock()
	state := stateRouted
	if !ok {
		state = stateStale
	}
	c, _ := tn.routeCheck(routeID, a, model, nowFn())
	switch {
	case entitlementOnly:
	case c.no():
		return laneDecision{}, "may not be dialled on " + routeID + " now: " + c.String()
	case !c.included():
		// Unpinned routing ranks every included account before a paid one;
		// a pin that dialled this one would spend what routing would not.
		return laneDecision{}, "would draw paid usage on " + routeID + " (" + c.String() +
			"); a pin chooses the account, never whether to pay"
	}
	tok := act.credential(tn, a)
	if tok == "" {
		return laneDecision{}, "has no usable credential"
	}
	return laneDecision{tok: tok, acct: a, reason: "pinned by the request", state: state, check: c}, ""
}

// pinRefusedTag is the request line's tag for a refused pin.
func pinRefusedTag(pin accountPin, route, why string) string {
	who := pin.account
	if pin.bad != "" {
		who = "?"
	}
	return " PIN-REFUSED [" + who + "] " + route + " (" + why + ")"
}

// writeAccountPinUnavailable answers a pin that cannot be honoured: HTTP 503
// in the Anthropic error envelope, the message naming the pin and why, marked
// X-Switch-Refusal: account_pinned_unavailable. x-should-retry: false, since
// an immediate retry meets the same pin; nothing else serves the request.
func writeAccountPinUnavailable(w http.ResponseWriter, tn *tenant, pin accountPin, why string) {
	var msg string
	if pin.bad != "" {
		msg = product + ": " + refAccountPinned + ": " + why + "."
	} else {
		msg = product + ": " + refAccountPinned + ": this request pins account " + strconv.Quote(pin.account) +
			" (" + accountPinHeader + "), which " + why + "."
	}
	msg += " The pin is honoured: no other account serves this request. " + checkHint(tn, "Check")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Switch-Refusal", refAccountPinned)
	w.Header().Set("x-should-retry", "false")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": "api_error", "message": msg},
	})
}
