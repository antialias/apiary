package main

// Shared HTTP handlers for the Inbound Antigravity (`agy`) Enterprise Gateway door:
//
//	GET  /agy/v1/models              list chat workload classes routable on the OpenAI wire
//	POST /agy/v1/chat/completions    OpenAI Chat Completions wire (streaming + tools)
//	POST /agy/v1beta:*               Enterprise Gateway telemetry acknowledgement (200 OK {})
//
// Mounted under `/agy` so `AGY_LLM_GATEWAY_URL=https://switch.apiary.wtf/agy`
// gets its own clean `GET /agy/v1/models` without colliding with the image door's
// `GET /v1/models`. Also served on `:8787` (behind clientGate, for the LAN tenant)
// in both shared and household editions.

import (
	"encoding/json"
	"net/http"
	"sort"
)

const (
	hpAgyModelsPath      = "/agy/v1/models"
	hpAgyChatPath        = "/agy/v1/chat/completions"
	hpChatPath           = "/v1/chat/completions"
	hpAgyTelemetryPrefix = "/agy/v1beta:"
)

type agyModelRow struct {
	ID            string `json:"id"`
	Object        string `json:"object"`
	Created       int64  `json:"created"`
	OwnedBy       string `json:"owned_by"`
	DisplayName   string `json:"display_name,omitempty"`
	ContextLength int    `json:"context_length"`
}

func agyClassPriority(name string) int {
	switch name {
	case "capable":
		return 0
	case "fast":
		return 1
	case "frontier":
		return 2
	default:
		return 3
	}
}

// tenantClassHasWireProvider reports whether className has at least one
// non-Anthropic member usable on the OpenAI inbound wire (D2). If tn.pref.classes
// has no entry for className (e.g. a synthetic registry-only unit test), it
// defaults to true so registry rows remain visible.
func (tn *tenant) classHasWireProvider(className string) bool {
	tn.pref.mu.RLock()
	cls, ok := tn.pref.classes[className]
	tn.pref.mu.RUnlock()
	if !ok || len(cls.Members) == 0 {
		return true
	}
	for _, m := range cls.Members {
		if m.Kind != "anthropic" && m.Kind != kindHarness {
			return true
		}
	}
	return false
}

// agyModelsHandlerFor serves `GET /agy/v1/models` for tenant tn: every chat
// workload class routable on the OpenAI wire, ordered with `capable` first so
// `agy` without `--model` selects `capable` by default. Each row carries the
// class's effective context window as `context_length` (the same source as
// `context_window` on `/v1/models`).
func agyModelsHandlerFor(w http.ResponseWriter, r *http.Request, tn *tenant) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "GET required"})
		return
	}
	if tn == nil {
		writeNoTenant(w, "")
		return
	}
	if !tn.classRowsLoaded() {
		writeOpenAIError(w, http.StatusServiceUnavailable, "api_error", "registry_not_loaded",
			"the workload-class registry has not loaded yet — retry shortly")
		return
	}
	rows, _ := tn.classRowsSnapshot()
	data := make([]agyModelRow, 0, len(rows))
	for _, e := range rows {
		if e.disabledReason != "" || e.pickerHidden || e.Modality != "" {
			continue
		}
		if !tn.classHasWireProvider(e.Class) {
			continue
		}
		data = append(data, agyModelRow{
			ID:            e.Class,
			Object:        "model",
			Created:       0,
			OwnedBy:       "apiary",
			DisplayName:   e.Display,
			ContextLength: e.ContextWindow,
		})
	}
	sort.Slice(data, func(i, j int) bool {
		pi, pj := agyClassPriority(data[i].ID), agyClassPriority(data[j].ID)
		if pi != pj {
			return pi < pj
		}
		return data[i].ID < data[j].ID
	})
	_ = json.NewEncoder(w).Encode(struct {
		Object string        `json:"object"`
		Data   []agyModelRow `json:"data"`
	}{Object: "list", Data: data})
}

func agyTelemetryHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{}`))
}
