package main

// Shared HTTP handlers for the whole-harness task door (C19):
//
//	POST /_switch/task          bind a task class run
//	POST /_switch/task/<run>    report a bound run's raw outcome
//
// Served on :8787 (behind clientGate, for the LAN tenant) via switchHandler,
// and on the HTTPS proxy door (behind hpDeviceLogin, for the token's tenant)
// via door_task_household.go.

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

const (
	hpDoorTaskPath   = "/_switch/task"
	hpDoorTaskPrefix = "/_switch/task/"
	taskBodyMaxBytes = 4 << 20 // 4 MiB ceiling for task report envelopes
)

func taskHandlerFor(w http.ResponseWriter, r *http.Request, tn *tenant) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "POST required"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, taskBodyMaxBytes+1))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "cannot read request body"})
		return
	}
	if len(body) > taskBodyMaxBytes {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "request body too large"})
		return
	}
	now := nowFn()
	if r.URL.Path == hpDoorTaskPath {
		var req taskBindReq
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid JSON body"})
			return
		}
		code, resp, _ := tn.bindTask(req, 0, nil, "", now)
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}
	if strings.HasPrefix(r.URL.Path, hpDoorTaskPrefix) {
		runID := strings.TrimPrefix(r.URL.Path, hpDoorTaskPrefix)
		if runID == "" || strings.Contains(runID, "/") {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid run id"})
			return
		}
		var req taskReportReq
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid JSON body"})
			return
		}
		code, resp := tn.reportTask(runID, req, now)
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": "not found"})
}
