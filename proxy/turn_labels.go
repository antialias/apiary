package main

import (
	"context"
	"net/http"
	"strings"
)

// Two labels the turn event carries beside the harness, for a consumer that
// groups unattended runs apart from interactive sessions.
//
// entrypoint is Claude Code's own: the cc_entrypoint field of the billing
// header it puts first in `system` ("cli" for an interactive session,
// "sdk-cli" for `claude -p`). A wire fact like the harness, carried for
// every tenant.
//
// service is what a caller names itself with the X-Apiary-Service request
// header: a service that runs Claude Code unattended sets it, for instance
// through ANTHROPIC_CUSTOM_HEADERS. It is a caller-chosen label like a
// session's folder or name, so a metadata-only tap withholds it. The header
// is the proxy's alone: requestHandler takes it off the request before
// anything is forwarded, and the HTTPS-proxy pass-through drops it too, so
// no provider ever sees it.

// apiaryServiceHeader names the caller's service. Request-only, never sent
// upstream.
const apiaryServiceHeader = "X-Apiary-Service"

// turnLabelMax bounds both labels: ^[a-z0-9][a-z0-9-]{0,31}$.
const turnLabelMax = 32

// narrowTurnLabel is s when it is a short lowercase slug, else "". Nothing a
// client sends reaches the event in any other shape.
func narrowTurnLabel(s string) string {
	if s == "" || len(s) > turnLabelMax {
		return ""
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '-' && i > 0:
		default:
			return ""
		}
	}
	return s
}

// ccEntrypoint is the cc_entrypoint value of a Claude Code billing header
// (reqFacts.FirstSystem), narrowed; "" when there is no billing header or no
// usable value.
func ccEntrypoint(firstSystemText string) string {
	if !strings.HasPrefix(firstSystemText, tapBillingHeader) {
		return ""
	}
	rest := firstSystemText[len(tapBillingHeader):]
	for _, field := range strings.Split(rest, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(field), "=")
		if ok && k == "cc_entrypoint" {
			return narrowTurnLabel(v)
		}
	}
	return ""
}

// serviceLabel is the request's X-Apiary-Service, trimmed, lowercased and
// narrowed; "" when absent or unusable.
func serviceLabel(h http.Header) string {
	return narrowTurnLabel(strings.ToLower(strings.TrimSpace(h.Get(apiaryServiceHeader))))
}

// Both labels are worked out on the request path and carried on its context,
// as the harness is: the service before its header is dropped, the entrypoint
// where the body is first read.
type serviceKeyT struct{}
type entrypointKeyT struct{}

func withService(ctx context.Context, s string) context.Context {
	return context.WithValue(ctx, serviceKeyT{}, s)
}

func serviceFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	s, _ := ctx.Value(serviceKeyT{}).(string)
	return s
}

func withEntrypoint(ctx context.Context, s string) context.Context {
	return context.WithValue(ctx, entrypointKeyT{}, s)
}

func entrypointFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	s, _ := ctx.Value(entrypointKeyT{}).(string)
	return s
}
