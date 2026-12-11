package main

// Google's Gemini API wire (shared): Gemini 4 chat models (gemini-4-hydrogen,
// gemini-4-neon, gemini-4-carbon) via stateless streamGenerateContent?alt=sse.
// Optional image-door extensions can attach additional methods to googleWire.
//
// Each call binds the key of the account it is dialled on (dispensed per
// tenant by the brain's GET /api-key?account=<id>, sent as x-goog-api-key,
// never in the URL). An account with no key is unroutable (unsent,
// unrecorded); a refused key is dropped from the cache and recorded
// not_entitled on the account.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// googleBaseURL is the Gemini Developer API base URL.
	googleBaseURL = "https://generativelanguage.googleapis.com"
	// googleUnit is the unit Google's prices and the account's pot are in.
	googleUnit = "usd"
	// googlePot is the account's one money pot (pot id "<account>/balance").
	googlePot = "balance"
	// googleTokensPerRate is the token denominator for per-1M USD rates.
	googleTokensPerRate = 1e6
)

// The google provider: its row is built from SWITCH_GOOGLE_UPSTREAM.
func init() {
	providerSpecs = append(providerSpecs, providerSpec{name: "google", fromEnv: googleFromEnv, build: func() *provider {
		if googleUpstream == "" {
			return nil
		}
		if t := parseDirectTarget("SWITCH_GOOGLE_UPSTREAM", googleUpstream); t != nil {
			return &provider{name: "google", target: t, wire: newGoogleWire(t)}
		}
		return nil
	}})
}

// googleUpstream is SWITCH_GOOGLE_UPSTREAM, else googleBaseURL ("off"
// disables the provider). Set from the environment in main (the package
// default keeps tests hermetic).
var googleUpstream string

// googleShape is a refusal's shape, read by googleRefusal.
type googleShape string

const (
	googleNoCredits   googleShape = "no_credits"  // 402: the Prepay balance is at $0
	googleDailyLimit  googleShape = "daily_limit" // 429 naming a per-day quota
	googleRateLimit   googleShape = "rate_limit"  // any other 429
	googleAuth        googleShape = "auth"        // the key refused
	googleEntitlement googleShape = "entitlement" // the project: API off, billing
	googleModelShape  googleShape = "model"       // 404: the model is not this key's
	googleInvalid     googleShape = "invalid"     // the request itself
	googleBlocked     googleShape = "blocked"     // a 200 whose prompt was blocked
	googleNoImage     googleShape = "no_image"    // a 200 with no image: safety, recitation, none drawn
	googleOverloaded  googleShape = "overloaded"  // 5xx
	googleUnreadable  googleShape = "unreadable"  // a 200 whose body could not be read
	googleReserve     googleShape = "reserve"     // trip's own: the check no longer admits it
	googleUncounted   googleShape = "uncounted"   // trip's own: the ledger counts no charge on the pot
	googleNoKey       googleShape = "no_key"      // trip's own: the key went between prepare and the call
)

// googleWire speaks to the Gemini API. Each call binds the key of the account
// it is dialled on (key, the brain's dispense); dropKey forgets that
// account's cached key after Google refused it.
type googleWire struct {
	target  *url.URL
	client  *http.Client
	key     func(tn *tenant, ctx context.Context, account string) (string, error)
	dropKey func(tn *tenant, account string)
}

func newGoogleWire(target *url.URL) googleWire {
	return googleWire{target: target, client: &http.Client{
		// The key rides a header: never follow a redirect with it.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, key: (*tenant).getAPIKey, dropKey: (*tenant).dropAPIKey}
}

// keyFor is the account's key for the request's tenant (ctx): the one guard
// first, so no tenant is dispensed another's account.
func (w googleWire) keyFor(ctx context.Context, account string) (string, error) {
	tn := tenantFrom(ctx)
	if tn == nil {
		return "", errors.New("no tenant on the request")
	}
	if _, _, err := tn.actuatorFor(account); err != nil {
		return "", err
	}
	if w.key != nil {
		return w.key(tn, ctx, account)
	}
	return tn.getAPIKey(ctx, account)
}

// keyMissing is why the account has no key to send ("" = it has one).
func (w googleWire) keyMissing(ctx context.Context, account string) string {
	if _, err := w.keyFor(ctx, account); err != nil {
		return "no Google key: " + err.Error()
	}
	return ""
}

func (googleWire) authLabel() string { return "google-key" }
func (googleWire) name() string      { return "google" }

// refusal is Google's refusal adapter (googleRefusal).
func (googleWire) refusal(resp *http.Response, model string) refusal {
	return googleRefusal(resp, model)
}

// refusedKeyText is the door's words for a refused key with no member left.
func (googleWire) refusedKeyText() string {
	return "Google refused the key the brain dispensed for its account; the owner's Gemini API key " +
		"(the brain's creds/google.json) may need replacing"
}

// owns reports whether an outbound request targets Google's Gemini generateContent
// or streamGenerateContent endpoints. Path-based so zero-value googleWire{} in
// translatingWires identifies hops across mid-request class rebuilds.
func (w googleWire) owns(req *http.Request) bool {
	if req == nil || req.URL == nil {
		return false
	}
	p := req.URL.Path
	if !strings.Contains(p, "/v1beta/models/") {
		return false
	}
	return strings.HasSuffix(p, ":streamGenerateContent") || strings.HasSuffix(p, ":generateContent")
}

func googleGeneratePath(model string) string {
	return "/v1beta/models/" + model + ":generateContent"
}

func googleStreamPath(model string) string {
	return "/v1beta/models/" + model + ":streamGenerateContent"
}

// prepare translates an inbound Anthropic /v1/messages request into a Gemini
// generateContent body and binds the dialled account's Gemini API key.
func (w googleWire) prepare(info *reqInfo, body []byte, inPath string) string {
	if inPath != "/v1/messages" {
		return "the google gemini lane serves /v1/messages only (got " + inPath + ")"
	}
	account := info.poolAccount
	if account == "" && info.check.Pot != "" {
		account, _, _ = strings.Cut(info.check.Pot, "/")
	}
	if account == "" {
		return "no account was dialled for this google member"
	}
	if info.tenant == nil {
		return "no tenant on the request"
	}
	key, err := w.keyFor(withTenant(context.Background(), info.tenant), account)
	if err != nil {
		return "no Google key for " + account + ": " + err.Error()
	}
	if isAnthropicThreadContinue(body) {
		// Reject stateful message-threads continue locally (400 in tripHop) so
		// Claude Code immediately falls back to thread: create with full history
		// instead of silently losing context on plain-text follow-up turns.
		var m struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		_ = json.Unmarshal(body, &m)
		info.body = nil
		info.token = key
		info.account = m.Model
		info.poolAccount = account
		info.clientStream = m.Stream
		return ""
	}
	gbody, cs, model, err := translateAnthropicToGemini(body)
	if err != nil {
		return "gemini translation failed: " + err.Error()
	}
	info.body = gbody
	info.token = key
	info.account = model
	info.poolAccount = account
	info.clientStream = cs
	return ""
}

// localReject short-circuits stateful message-threads continue requests with a
// client 400 so Claude Code resends full messages without dialing Google or
// failing over away from Gemini.
func (googleWire) localReject(info reqInfo) *http.Response {
	if info.imageModel != "" || len(info.body) > 0 {
		return nil
	}
	msg := `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"message-threads continue is not supported on this provider; resend full messages"}}`
	return &http.Response{
		StatusCode:    http.StatusBadRequest,
		Status:        "400 Bad Request",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(strings.NewReader(msg)),
		ContentLength: int64(len(msg)),
	}
}

// apply stamps the Gemini backend path, headers and replayable body onto out.
// Image hops (info.imageModel != "") keep the stripped shape consumed by trip.
func (w googleWire) apply(out *http.Request, info reqInfo) {
	basePath := ""
	if w.target != nil {
		basePath = w.target.Path
	} else if info.upstream != nil {
		basePath = info.upstream.Path
	}
	if info.imageModel != "" {
		out.URL.Path = joinBasePath(basePath, googleGeneratePath(info.imageModel))
		out.URL.RawQuery = ""
		out.Header = http.Header{}
		out.Body, out.ContentLength, out.GetBody = http.NoBody, 0, nil
		return
	}
	model := info.account
	out.URL.Path, out.URL.RawPath = joinBasePath(basePath, googleStreamPath(model)), ""
	out.URL.RawQuery = "alt=sse"
	out.Header = http.Header{
		"Content-Type":   {"application/json"},
		"Accept":         {"text/event-stream"},
		"X-Goog-Api-Key": {info.token},
	}
	gb := info.body
	out.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(gb)), nil
	}
}

// clientStream resolves whether the client asked to stream for a Gemini chat hop.
func (googleWire) clientStream(info reqInfo) bool {
	if info.classCtx != nil {
		return wantsStream(info.classCtx.origBody)
	}
	return info.clientStream
}

// translate converts an upstream Gemini chat response back into the Anthropic
// contract (SSE stream or aggregated JSON) and settles ledger, served and
// health scoring. Image hops (info.imageModel != "") pass through untouched.
func (w googleWire) translate(resp *http.Response, info reqInfo) *http.Response {
	if resp == nil || info.imageModel != "" {
		return resp
	}
	if resp.StatusCode != http.StatusOK {
		return w.translateError(resp, info)
	}
	member := ""
	if info.wire != nil {
		member = info.eff
	}
	var hs *hopScore
	if info.classCtx != nil && info.classCtx.tenant.health != nil && resp.Request != nil {
		cc := info.classCtx
		skey := cc.served.snapshot().member
		hs = &hopScore{ctx: resp.Request.Context(), key: skey, cc: cc, lease: cc.leaseFor(skey)}
	}
	var up *upstreamTrace
	if resp.Request != nil {
		if d := decisionFrom(resp.Request.Context()); d != nil {
			up = newUpstreamTrace(resp.Request.Context(), hopHeadAt(resp.Request.Context()))
			d.upstream(up)
		}
	}
	model := info.account
	if info.classCtx != nil {
		if m := info.classCtx.served.snapshot().model; m != "" {
			model = m
		}
	}
	var led *ledgerHop
	if resp.Request != nil && info.tenant != nil {
		led = info.tenant.armLedger(resp.Request.Context(), servedCheck(resp.Request, info), model)
	}
	var srv *servedCap
	if resp.Request != nil {
		if c := servedCapOf(resp.Request.Context()); c.armedAs(servedGoogle) {
			srv = c
		}
	}
	return translateGeminiResponse(resp, w.clientStream(info), model, member, info.ratio, info.scale, hs, up, led, srv)
}

// translateError turns a non-200 Gemini chat response into an Anthropic JSON
// error envelope, rewriting over-window 400s to "prompt is too long" and
// dropping the cached key when Google rejects it.
func (w googleWire) translateError(resp *http.Response, info reqInfo) *http.Response {
	raw := bufferResp(resp)
	shape, status, retryAfter := googleErrorShape(resp.StatusCode, raw)
	if retryAfter != "" && resp.Header.Get("Retry-After") == "" {
		resp.Header.Set("Retry-After", retryAfter)
	}
	if shape == googleAuth && info.tenant != nil && info.poolAccount != "" {
		if w.dropKey != nil {
			w.dropKey(info.tenant, info.poolAccount)
		} else {
			info.tenant.dropAPIKey(info.poolAccount)
		}
	}
	var e googleErrorBody
	_ = json.Unmarshal(raw, &e)
	msg := strings.TrimSpace(e.Error.Message)
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	if resp.StatusCode == http.StatusBadRequest && geminiIsOverWindow(msg) {
		msg = "prompt is too long: " + msg
	} else {
		msg = "google gemini upstream: " + msg
	}
	errType := geminiAnthropicErrType(status)
	body, _ := json.Marshal(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": errType, "message": msg},
	})
	resp.StatusCode = status
	resp.Status = strconv.Itoa(status) + " " + http.StatusText(status)
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Type", "application/json")
	resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
	resp.Header.Del("Content-Encoding")
	resp.TransferEncoding = nil
	return resp
}

// reauth drops the cached Google API key on a 401 and retries once if the
// brain dispenses a different key than the one Google just refused.
func (w googleWire) reauth(out *http.Request) bool {
	if out == nil {
		return false
	}
	info, ok := out.Context().Value(infoKey).(reqInfo)
	if !ok || info.imageModel != "" {
		return false
	}
	tn := info.tenant
	if tn == nil {
		tn = tenantFrom(out.Context())
	}
	account := info.poolAccount
	if tn == nil || account == "" {
		return false
	}
	oldKey := out.Header.Get("X-Goog-Api-Key")
	if w.dropKey != nil {
		w.dropKey(tn, account)
	} else {
		tn.dropAPIKey(account)
	}
	key, err := w.keyFor(withTenant(out.Context(), tn), account)
	if err != nil || key == "" || key == oldKey {
		return false
	}
	out.Header.Set("X-Goog-Api-Key", key)
	return true
}

// googleErrorBody is Google's error: code, message, status and details, of
// which this client reads ErrorInfo's reason, QuotaFailure's quota ids and
// RetryInfo's delay.
type googleErrorBody struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Type       string `json:"@type"`
			Reason     string `json:"reason"`
			RetryDelay string `json:"retryDelay"`
			Violations []struct {
				QuotaID     string `json:"quotaId"`
				QuotaMetric string `json:"quotaMetric"`
			} `json:"violations"`
		} `json:"details"`
	} `json:"error"`
}

// googleErrorShape names a non-200 (the generateContent error table): its
// shape, the status trip answers with (a refused key is a 401, so the door's
// words name the key) and the Retry-After its RetryInfo asks.
func googleErrorShape(sc int, raw []byte) (shape googleShape, status int, retryAfter string) {
	var e googleErrorBody
	_ = json.Unmarshal(raw, &e) // an unreadable body is told by its status alone
	reasons := map[string]bool{}
	perDay := false
	for _, d := range e.Error.Details {
		if d.Reason != "" {
			reasons[d.Reason] = true
		}
		if d.RetryDelay != "" {
			if dur, err := time.ParseDuration(d.RetryDelay); err == nil && dur > 0 {
				retryAfter = strconv.Itoa(int(math.Ceil(dur.Seconds())))
			}
		}
		for _, v := range d.Violations {
			if strings.Contains(strings.ToLower(v.QuotaID+" "+v.QuotaMetric), "perday") {
				perDay = true
			}
		}
	}
	msg := strings.ToLower(e.Error.Message)
	billing := reasons["BILLING_DISABLED"] || strings.Contains(msg, "billing")
	switch {
	case sc == http.StatusPaymentRequired:
		return googleNoCredits, sc, ""
	case sc == http.StatusTooManyRequests && perDay:
		return googleDailyLimit, sc, retryAfter
	case sc == http.StatusTooManyRequests:
		return googleRateLimit, sc, retryAfter
	case sc == http.StatusUnauthorized,
		sc == http.StatusBadRequest && (reasons["API_KEY_INVALID"] || strings.Contains(msg, "api key not valid")),
		sc == http.StatusForbidden && !reasons["SERVICE_DISABLED"] && !billing:
		return googleAuth, http.StatusUnauthorized, ""
	case sc == http.StatusForbidden, sc == http.StatusBadRequest && e.Error.Status == "FAILED_PRECONDITION":
		return googleEntitlement, sc, ""
	case sc == http.StatusNotFound:
		return googleModelShape, sc, ""
	case sc == http.StatusBadRequest:
		return googleInvalid, sc, ""
	case sc >= 500:
		return googleOverloaded, sc, ""
	}
	return "", sc, ""
}

// ---- the refusal (§2.6) ----

// googleRefusal is the Google adapter, reading either the trip shape header
// (image trips) or the raw HTTP error body (chat hops).
func googleRefusal(resp *http.Response, model string) refusal {
	shape := googleShape(resp.Header.Get(tripShapeHeader))
	code := resp.Header.Get(tripCodeHeader)
	b := bufferResp(resp)
	if shape == "" {
		var retryAfter string
		shape, _, retryAfter = googleErrorShape(resp.StatusCode, b)
		if retryAfter != "" && resp.Header.Get("Retry-After") == "" {
			resp.Header.Set("Retry-After", retryAfter)
		}
	}
	detail := refDetail(b, http.StatusText(resp.StatusCode))
	if code != "" {
		detail = code + ": " + detail
	}
	one := func(class string, lim refLimit) refusal {
		return refusal{class: class, limits: []refLimit{lim}, detail: detail, body: b}
	}
	switch shape {
	case googleNoCredits:
		return one(refUnpaid, refLimit{name: googlePot, kind: limPot})
	case googleDailyLimit:
		l := refLimit{name: modelLimit(model), kind: limModel}
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			l.resets = nowFn().Add(time.Duration(s) * time.Second)
		} else {
			l.resets = nextMidnightPacific(nowFn())
		}
		return one(refSpent, l)
	case googleRateLimit:
		return refusal{class: refThrottled, detail: detail, body: b}
	case googleAuth:
		return one(refNotEntitled, refLimit{name: limitEntitlement, kind: limEntitlement, key: true})
	case googleEntitlement:
		return one(refNotEntitled, refLimit{name: limitEntitlement, kind: limEntitlement})
	case googleModelShape:
		return one(refNotEntitled, refLimit{name: modelLimit(model), kind: limModel})
	case googleInvalid, googleBlocked:
		return refusal{class: refInvalid, code: code, detail: detail, body: b}
	case googleNoImage:
		return refusal{class: refWrongMember, code: "google_no_image", detail: detail, body: b}
	case googleReserve:
		return refusal{class: refWrongMember, detail: detail, body: b}
	case googleUncounted, googleNoKey:
		return refusal{class: refWrongMember, code: code, detail: detail, body: b}
	case googleOverloaded, googleUnreadable:
		return refusal{class: refDegraded, detail: detail, body: b}
	}
	if resp.StatusCode >= 500 {
		return refusal{class: refDegraded, detail: detail, body: b}
	}
	return refusal{body: b}
}

// nextMidnightPacific returns the next midnight in America/Los_Angeles (the
// documented reset boundary for Gemini API per-day quotas), falling back to
// fixed UTC-8 when tzdata is absent.
func nextMidnightPacific(now time.Time) time.Time {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		loc = time.FixedZone("PST", -8*3600)
	}
	t := now.In(loc)
	return time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc)
}

// Env (read by googleFromEnv):
//
//	SWITCH_GOOGLE_UPSTREAM  the Gemini API, the google provider (default
//	                        https://generativelanguage.googleapis.com;
//	                        "off" disables). Its key is dispensed by the
//	                        brain's /api-key — no key env (apikey.go).
func googleFromEnv() {
	googleUpstream = googleBaseURL
	if v := strings.TrimRight(os.Getenv("SWITCH_GOOGLE_UPSTREAM"), "/"); v != "" {
		if strings.EqualFold(v, "off") || v == "0" {
			googleUpstream = ""
		} else {
			googleUpstream = v
		}
	}
}
