package main

// The list every provider is held to (refusal.go). A provider says "signed
// out" or "spent" in its own words, and the walk does the same thing for all
// of them: a refusal that is the provider's or the account's moves on to the
// next member, and one that is the request's goes back to the client. Three
// tests hold it:
//
//   - every meaning a provider can refuse with, in that provider's own words
//     (providerContract.says), or the reason it never says it;
//   - every 4xx and 5xx status with bodies no adapter knows, so an answer
//     nobody has seen yet still has a class and never ends a request it
//     should not;
//   - every wire in the package has an entry here, so a new provider cannot
//     be added without one.

import (
	"context"
	"errors"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"net/http"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"
)

// What a refusal can mean. Each provider has words for each, or a reason.
const (
	saysSignedOut  = "signed out"
	saysSpent      = "allowance spent"
	saysNoMoney    = "out of money"
	saysNoModel    = "model not offered"
	saysThrottled  = "too many requests"
	saysUnsafe     = "unsafe prompt"
	saysBadRequest = "bad request"
)

var refusalMeanings = []string{saysSignedOut, saysSpent, saysNoMoney, saysNoModel, saysThrottled, saysUnsafe, saysBadRequest}

// said is one answer, or why the provider never gives one.
type said struct {
	status int
	hdr    map[string]string
	body   string
	never  string // the provider has no such refusal, and why
	// unheld: why this refusal leaves nothing behind, where the rule is that
	// the account is skipped for a while (signed out, spent, out of money).
	unheld string
}

type providerContract struct {
	m           classMemberPref
	wire        wire // nil: Anthropic's own lane, which has none
	chat, image bool // the requests it serves
	// answer is what the walk sees of an upstream answer, where the wire
	// reads it first; nil passes it on as it came.
	answer func(status int, hdr map[string]string, body string) *http.Response
	says   map[string]said
}

// providerContracts is the list; an edition's own providers add theirs.
var providerContracts = []providerContract{
	{m: memAnth, chat: true, says: map[string]said{
		// The proxy's own 403, once a renewed sign-in is refused too.
		saysSignedOut: {status: 403, hdr: map[string]string{signInHeader: signInRefused}, body: `{"type":"error","error":{"type":"permission_error","message":"sign-in refused"}}`},
		saysSpent: {status: 429, hdr: map[string]string{
			"anthropic-ratelimit-unified-status":               "rejected",
			"anthropic-ratelimit-unified-representative-claim": "five_hour",
			"anthropic-ratelimit-unified-5h-status":            "rejected",
			"anthropic-ratelimit-unified-5h-reset":             strconv.FormatInt(time.Now().Add(2*time.Hour).Unix(), 10),
		}, body: `{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit."}}`},
		saysNoMoney:    {status: 400, body: anthCreditTooLow400},
		saysNoModel:    {status: 404, body: `{"type":"error","error":{"type":"not_found_error","message":"model: claude-x"}}`},
		saysThrottled:  {status: 429, body: `{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`},
		saysUnsafe:     {status: 400, body: `{"type":"error","error":{"type":"invalid_request_error","message":"Output blocked by content filtering policy"}}`},
		saysBadRequest: {status: 400, body: anthInvalid400},
	}},
	{m: memGpt, wire: codexWire{}, chat: true, image: true, says: map[string]said{
		saysSignedOut:  {status: 401, body: `{"detail":"Unauthorized"}`},
		saysSpent:      {status: 429, body: codexS9FiveHour},
		saysNoMoney:    {status: 429, body: codexInsufficient429},
		saysNoModel:    {status: 400, body: codexModelNotOffered400},
		saysThrottled:  {status: 429, body: codexSlowDown429},
		saysUnsafe:     {status: 400, body: `{"error":{"type":"image_generation_user_error","code":"moderation_blocked","message":"Your request was rejected by the safety system."}}`},
		saysBadRequest: {status: 400, body: codexInvalid400},
	}},
	{m: memKimi, wire: bearerWire{}, chat: true, says: map[string]said{
		saysSignedOut:  {status: 401, body: `{"type":"error","error":{"type":"authentication_error","message":"Invalid Authentication"}}`},
		saysSpent:      {status: 403, body: kimi403FiveHour},
		saysNoMoney:    {status: 429, body: kimiCredit429},
		saysNoModel:    {status: 403, body: kimiModel403},
		saysThrottled:  {status: 429, body: kimiConcurrent429},
		saysUnsafe:     {status: 400, body: `{"error":{"type":"content_filter","message":"The request was rejected because it was considered high risk"}}`},
		saysBadRequest: {status: 400, body: `{"error":{"type":"invalid_request_error","message":"bad"}}`},
	}},
	{m: classMemberPref{ID: "google/g", Kind: "provider", Provider: "google", Model: "g"}, wire: googleWire{}, chat: true, image: true, says: map[string]said{
		saysSignedOut: {status: 400, body: `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"API key not valid. Please pass a valid API key.","details":[{"reason":"API_KEY_INVALID"}]}}`},
		saysSpent:     {status: 429, body: `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota","details":[{"violations":[{"quotaId":"GenerateRequestsPerDayPerProjectPerModel"}]}]}}`},
		saysNoMoney:   {status: 402, body: `{"error":{"code":402,"message":"prepaid credits are used up"}}`},
		saysNoModel:   {status: 404, body: `{"error":{"code":404,"status":"NOT_FOUND","message":"models/g is not found"}}`},
		saysThrottled: {status: 429, body: `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"slow down"}}`},
		saysUnsafe: {status: 400, hdr: map[string]string{tripShapeHeader: string(googleBlocked), tripCodeHeader: "prompt_blocked"},
			body: `{"error":"the prompt was blocked"}`},
		saysBadRequest: {status: 400, body: `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"some_field is not supported for this model."}}`},
	}},
}

// wiresWithNoContract are the wires no request is routed to, and why.
var wiresWithNoContract = map[string]string{
	"stripWire": "only names a provider whose upstream is not configured; nothing is sent on it",
}

// contractImage is an image request with nothing in it: what imageAsked sees.
type contractImage struct{}

func (contractImage) kind() requestKind { return chatKind{} }
func (contractImage) refusalRoutes([]classMemberPref, classReq, []unavailRoute, time.Time) {
}

// ask is the walk's reading of one upstream answer to a chat or an image
// request: the refusal, and what the ladder does with it.
func (c providerContract) ask(image bool, status int, hdr map[string]string, body string) (refusal, hopOutcome) {
	answer := c.answer
	if answer == nil {
		answer = hResp
	}
	info := reqInfo{}
	if image {
		info.classCtx = &classRoute{classReq: classReq{image: contractImage{}}}
	}
	ctx := context.WithValue(withTenant(context.Background(), lan), infoKey, info)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://upstream.test/", nil)
	fresh := func() *http.Response {
		r := answer(status, hdr, body)
		r.Request = req
		return r
	}
	return lan.rungRefusal(c.m, fresh()), classify(c.m, ctx, fresh(), nil)
}

// kinds are the requests the provider serves: false chat, true image.
func (c providerContract) kinds() (out []bool) {
	if c.chat {
		out = append(out, false)
	}
	if c.image {
		out = append(out, true)
	}
	return out
}

// withContractProviders configures every provider of the list.
func withContractProviders(t *testing.T) {
	t.Helper()
	old := providers
	providers = nil
	for _, c := range providerContracts {
		if c.wire != nil {
			providers = append(providers, &provider{name: c.m.Provider, wire: c.wire})
		}
	}
	t.Cleanup(func() { providers = old })
}

func requestName(image bool) string {
	if image {
		return "image"
	}
	return "chat"
}

func TestEveryProviderRefusesTheSameWay(t *testing.T) {
	withContractProviders(t)
	for _, c := range providerContracts {
		for _, meaning := range refusalMeanings {
			s, ok := c.says[meaning]
			if !ok {
				t.Errorf("%s has no %q: add its words for it, or say why it never answers that", c.m.ID, meaning)
				continue
			}
			if s.never != "" {
				continue
			}
			for _, image := range c.kinds() {
				r, out := c.ask(image, s.status, s.hdr, s.body)
				moves := out.ladder == ladderWalkQuota
				want := meaning != saysUnsafe && (meaning != saysBadRequest || image)
				if moves != want || r.walks() != want {
					t.Errorf("%s, %s, %q: class %q, walks %v, ladder %v, want moving on = %v",
						c.m.ID, requestName(image), meaning, r.class, r.walks(), out.ladder, want)
				}
				switch meaning {
				case saysSignedOut, saysSpent, saysNoMoney:
					held := r.records() && (len(r.limits) > 0 || r.class == refSignIn)
					if held == (s.unheld != "") {
						t.Errorf("%s, %s, %q: class %q with limits %v: held = %v, and unheld says %q",
							c.m.ID, requestName(image), meaning, r.class, r.limits, held, s.unheld)
					}
				}
			}
		}
	}
}

// An answer nobody has seen yet: every status, with bodies no adapter knows.
// Only the statuses that say the request itself is at fault may end a chat
// request, and none ends an image request.
func TestNoUnknownAnswerEndsARequestItShouldNot(t *testing.T) {
	withContractProviders(t)
	known := map[string]bool{refSpent: true, refUnpaid: true, refNotEntitled: true, refThrottled: true,
		refSignIn: true, refDegraded: true, refWrongMember: true, refInvalid: true}
	notTheRequests := map[int]bool{401: true, 402: true, 403: true, 404: true, 405: true, 408: true, 410: true, 429: true}
	bodies := []string{"", "{}", "[1]", "null", "<html>Bad gateway</html>", `{"error":"x"}`, `{"detail":"x"}`,
		`{"error":{"type":"x","code":"x","message":"x"}}`, `{"error":{"code":499,"message":"x"}}`, `{"error":{"mess`}
	for _, c := range providerContracts {
		for _, image := range c.kinds() {
			for status := 400; status < 600; status++ {
				for _, body := range bodies {
					r, out := c.ask(image, status, nil, body)
					stops := !r.walks() && r.class != refDegraded
					switch {
					case !known[r.class]:
						t.Errorf("%s, %s, %d %q: class %q is none of the list", c.m.ID, requestName(image), status, body, r.class)
					case out.ladder == ladderReturn:
						t.Errorf("%s, %s, %d %q: the ladder has no rule for it", c.m.ID, requestName(image), status, body)
					case stops != (out.ladder == ladderStop):
						t.Errorf("%s, %s, %d %q: class %q, but the ladder says %v", c.m.ID, requestName(image), status, body, r.class, out.ladder)
					case stops && (image || status >= 500 || notTheRequests[status]):
						t.Errorf("%s, %s, %d %q: class %q ends the request", c.m.ID, requestName(image), status, body, r.class)
					case status == 400 && !image && !stops:
						t.Errorf("%s, chat, 400 %q: class %q moves on from the request's own fault", c.m.ID, body, r.class)
					}
				}
			}
		}
		if out := classify(c.m, context.Background(), nil, errors.New("connection refused")); out.ladder == ladderStop || out.ladder == ladderReturn {
			t.Errorf("%s: an upstream that cannot be reached ends the request (ladder %v)", c.m.ID, out.ladder)
		}
	}
}

// Every wire of this build has an entry in the list, or a reason.
func TestEveryWireIsHeldToTheList(t *testing.T) {
	have := map[string]bool{}
	for _, c := range providerContracts {
		if c.wire != nil {
			have[reflect.TypeOf(c.wire).Name()] = true
		}
	}
	wires := wireTypes(t)
	if len(wires) < len(have) {
		t.Fatalf("found only the wires %v", wires)
	}
	for _, w := range wires {
		if !have[w] && wiresWithNoContract[w] == "" {
			t.Errorf("%s has no entry in providerContracts: say how it refuses, so the walk is checked against it (the other steps are in README.md, \"A new provider\")", w)
		}
	}
}

// wireTypes is every type of this build with the wire interface's authLabel
// method, read from the source.
func wireTypes(t *testing.T) []string {
	t.Helper()
	ctx := build.Default
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-tags" {
				ctx.BuildTags = strings.Split(s.Value, ",")
			}
		}
	}
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source to read: %v", err)
	}
	var out []string
	for _, f := range files {
		if in, err := ctx.MatchFile(".", f); err != nil || !in || strings.HasSuffix(f, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range parsed.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Name.Name != "authLabel" {
				continue
			}
			typ := fn.Recv.List[0].Type
			if star, ok := typ.(*ast.StarExpr); ok {
				typ = star.X
			}
			if id, ok := typ.(*ast.Ident); ok {
				out = append(out, id.Name)
			}
		}
	}
	return out
}
