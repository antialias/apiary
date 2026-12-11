package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func setupTaskTestTenant(t *testing.T) *tenant {
	t.Helper()
	resetTaskRuns()
	t.Cleanup(resetTaskRuns)

	now := float64(time.Now().Unix())
	used25 := 25.0
	used30 := 30.0
	resets := now + 7200
	openFalse := false

	tn := newTenant(tenantRow{Tenant: "ten_tasktestaaaaaaaaaaaaaaaaaa", Name: "task-test", Lan: true})
	tn.pref.mu.Lock()
	tn.pref.ok = true
	tn.pref.staleMax = 1800
	acctA := acctStanding{
		Provider: "anthropic",
		Kind:     "subscription",
		AsOf:     &now,
		Money:    map[string]moneyPot{"credits": {Open: &openFalse}},
	}
	acctA.Allowance.Windows = map[string]checkWindow{
		"five_hour": {UsedPct: &used25, ResetsAt: &resets, AsOf: &now},
	}
	gptAcct := acctStanding{
		Provider: "gpt",
		Kind:     "subscription",
		AsOf:     &now,
		Money:    map[string]moneyPot{"credits": {Open: &openFalse}},
	}
	gptAcct.Allowance.Windows = map[string]checkWindow{
		"seven_day": {UsedPct: &used30, ResetsAt: &resets, AsOf: &now},
	}
	tn.pref.accounts = map[string]acctStanding{
		"acct-a": acctA,
		"gpt":    gptAcct,
	}
	tn.pref.routes = map[string]routePref{
		"capable/lane:opus": {
			routePolicy: routePolicy{ID: "capable/lane:opus"},
			Kind:        "member",
			Class:       "capable",
			Member:      "lane:opus",
			Lane:        "opus",
			Provider:    "anthropic",
			Accounts:    []string{"acct-a"},
		},
		"task/harness:codex:gpt/gpt-6.1-sol": {
			routePolicy: routePolicy{ID: "task/harness:codex:gpt/gpt-6.1-sol", Scope: "gpt-6.1-sol"},
			Kind:        "member",
			Class:       "task",
			Member:      "harness:codex:gpt/gpt-6.1-sol",
			Provider:    "gpt",
			Accounts:    []string{"gpt"},
		},
		"task/harness:claude-code:class:capable": {
			routePolicy: routePolicy{ID: "task/harness:claude-code:class:capable"},
			Kind:        "member",
			Class:       "task",
			Member:      "harness:claude-code:class:capable",
		},
	}
	tn.pref.classes = map[string]classPref{
		"capable": {
			Display:       "Capable",
			ContextWindow: 200000,
			Members: []classMemberPref{
				{ID: "lane:opus", Priority: 1, Kind: kindAnthropic, Lane: "opus", Model: "claude-opus-5-5", Route: "capable/lane:opus"},
			},
		},
		"task": {
			Display:     "Task: any harness",
			Guidance:    "Whole task delegation.",
			RequestKind: modalityTask,
			Order:       classOrderPriority,
			Members: []classMemberPref{
				{ID: "harness:codex:gpt/gpt-6.1-sol", Priority: 1, Kind: kindHarness, Harness: harnessCodex, Account: "gpt", Model: "gpt-6.1-sol", Mode: "skip-permissions", Effort: true, Route: "task/harness:codex:gpt/gpt-6.1-sol"},
				{ID: "harness:claude-code:class:capable", Priority: 2, Kind: kindHarness, Harness: harnessClaudeCode, Class: "capable", Mode: "skip-permissions", Effort: true, Route: "task/harness:claude-code:class:capable"},
			},
		},
	}
	tn.pref.mu.Unlock()
	tn.updateClassRowsFromPreferred(tn.pref.classes, nil)
	return tn
}

func postTaskJSON(tn *tenant, path string, body any) *httptest.ResponseRecorder {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	rw := httptest.NewRecorder()
	taskHandlerFor(rw, req, tn)
	return rw
}

func TestTaskDoorBindReportAndWalk(t *testing.T) {
	tn := setupTaskTestTenant(t)

	// 1. Unknown class -> 404; chat class -> 422.
	if rw := postTaskJSON(tn, "/_switch/task", taskBindReq{Class: "nope"}); rw.Code != http.StatusNotFound {
		t.Fatalf("unknown class got %d, want 404", rw.Code)
	}
	if rw := postTaskJSON(tn, "/_switch/task", taskBindReq{Class: "capable"}); rw.Code != http.StatusUnprocessableEntity {
		t.Fatalf("chat class got %d, want 422", rw.Code)
	}

	// 2. Bind -> priority 1 (codex on gpt).
	rw := postTaskJSON(tn, "/_switch/task", taskBindReq{Class: "task", Effort: "high", Session: "sess-1", ParentHarness: harnessClaudeCode})
	if rw.Code != http.StatusCreated {
		t.Fatalf("bind got %d: %s", rw.Code, rw.Body.String())
	}
	var bindResp taskBindResp
	if err := json.Unmarshal(rw.Body.Bytes(), &bindResp); err != nil {
		t.Fatal(err)
	}
	if bindResp.Member.Harness != harnessCodex || bindResp.Member.Account == nil || *bindResp.Member.Account != "gpt" ||
		bindResp.Member.Model == nil || *bindResp.Member.Model != "gpt-6.1-sol" || bindResp.Member.Effort != "high" {
		t.Fatalf("unexpected bind member: %+v", bindResp.Member)
	}

	// 3. Report a spent refusal on codex -> records spent on gpt and walks to priority 2 (claude-code on capable).
	rep1 := postTaskJSON(tn, "/_switch/task/"+bindResp.Run, taskReportReq{
		Status:     "ERROR",
		Exit:       1,
		StderrTail: "You have hit your usage limit on Codex",
		DurationS:  2.4,
	})
	if rep1.Code != http.StatusOK {
		t.Fatalf("report 1 got %d: %s", rep1.Code, rep1.Body.String())
	}
	var r1 taskReportResp
	if err := json.Unmarshal(rep1.Body.Bytes(), &r1); err != nil {
		t.Fatal(err)
	}
	if r1.Outcome != "walk" || r1.Run == "" || r1.Member == nil || r1.Member.Harness != harnessClaudeCode ||
		r1.Member.Class == nil || *r1.Member.Class != "capable" {
		t.Fatalf("expected walk to claude-code on capable, got %+v", r1)
	}

	// Duplicate report on first run -> 410 run_over.
	if dup := postTaskJSON(tn, "/_switch/task/"+bindResp.Run, taskReportReq{Exit: 0}); dup.Code != http.StatusGone {
		t.Fatalf("duplicate report got %d, want 410", dup.Code)
	}

	// 4. Report success on claude-code -> outcome: done with extracted response.
	rep2 := postTaskJSON(tn, "/_switch/task/"+r1.Run, taskReportReq{
		Status: "SUCCESS",
		Exit:   0,
		Stdout: `{"type":"result","subtype":"success","is_error":false,"result":"fixed tests"}`,
	})
	if rep2.Code != http.StatusOK {
		t.Fatalf("report 2 got %d: %s", rep2.Code, rep2.Body.String())
	}
	var r2 taskReportResp
	if err := json.Unmarshal(rep2.Body.Bytes(), &r2); err != nil {
		t.Fatal(err)
	}
	if r2.Outcome != "done" || r2.Response != "fixed tests" {
		t.Fatalf("expected done/fixed tests, got %+v", r2)
	}

	// 5. Next bind skips spent gpt and binds directly to claude-code!
	rw2 := postTaskJSON(tn, "/_switch/task", taskBindReq{Class: "task", Effort: "medium"})
	if rw2.Code != http.StatusCreated {
		t.Fatalf("second bind got %d: %s", rw2.Code, rw2.Body.String())
	}
	var b2 taskBindResp
	_ = json.Unmarshal(rw2.Body.Bytes(), &b2)
	if b2.Member.Harness != harnessClaudeCode {
		t.Fatalf("expected claude-code after gpt spent record, got %+v", b2.Member)
	}
}

func TestTaskDoorDeadlineReturns410(t *testing.T) {
	tn := setupTaskTestTenant(t)
	old := taskRunDeadline
	taskRunDeadline = 10 * time.Millisecond
	t.Cleanup(func() { taskRunDeadline = old })

	rw := postTaskJSON(tn, "/_switch/task", taskBindReq{Class: "task"})
	if rw.Code != http.StatusCreated {
		t.Fatalf("bind got %d", rw.Code)
	}
	var b taskBindResp
	_ = json.Unmarshal(rw.Body.Bytes(), &b)
	time.Sleep(25 * time.Millisecond)

	rep := postTaskJSON(tn, "/_switch/task/"+b.Run, taskReportReq{Exit: 0, Stdout: "late"})
	if rep.Code != http.StatusGone || !strings.Contains(rep.Body.String(), "run_over") {
		t.Fatalf("expired report got %d %s, want 410 run_over", rep.Code, rep.Body.String())
	}
}

func TestClassesAPISurfacesTaskClassWithKindAndMembers(t *testing.T) {
	tn := setupTaskTestTenant(t)
	req := httptest.NewRequest(http.MethodGet, "/_switch/classes", nil)
	rw := httptest.NewRecorder()
	classesHandlerFor(rw, req, tn)
	if rw.Code != http.StatusOK {
		t.Fatalf("GET /_switch/classes got %d: %s", rw.Code, rw.Body.String())
	}
	var payload struct {
		Classes []classGuidanceRow `json:"classes"`
	}
	if err := json.Unmarshal(rw.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	var found *classGuidanceRow
	for i := range payload.Classes {
		if payload.Classes[i].Class == "task" {
			found = &payload.Classes[i]
		}
	}
	if found == nil {
		t.Fatalf("task class missing from /_switch/classes: %+v", payload.Classes)
	}
	if found.Kind != modalityTask || found.ID != "task" || len(found.Members) != 2 {
		t.Fatalf("unexpected task row: %+v", found)
	}
	if found.Members[0].Harness != harnessCodex || !found.Members[0].Effort ||
		found.Members[1].Harness != harnessClaudeCode || !found.Members[1].Effort {
		t.Fatalf("unexpected task members: %+v", found.Members)
	}
}
