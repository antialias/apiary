package main

// ---- whole-harness task delegation (C19) ----
//
// A task class (request_kind: "task") delegates a whole piece of work to a
// local coding harness (`claude -p`, `codex exec`, `agy -p`) running on the
// caller's machine. The switch stays in full control of routing, quota,
// failover and reporting via a two-exchange contract:
//
//   1. Bind:   POST /_switch/task        {class, effort, session, parent_harness, prime?}
//              -> 201 {run, member: {harness, account, class, model, effort, mode}, prime?, deadline_s, why}
//              -> 404 unknown class | 422 not a task class | 409 class_unavailable
//   2. Report: POST /_switch/task/<run>  {status, exit, stdout, stderr_tail, usage_raw, duration_s}
//              -> 200 {outcome: "done", response, why}
//              -> 200 {outcome: "walk", run, member, deadline_s, why}
//              -> 200 {outcome: "failed", reason, why}
//              -> 409 class_unavailable (walk exhausted by spent records)
//              -> 410 run_over (already reported or past deadline)
//
// The client holds a fixed harness -> executable table and refuses any harness
// or mode it does not know; the prompt and working folder never leave the
// laptop.

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// Default deadline for a single delegated task run before the switch closes it
// failed(timeout) and answers late reports 410 run_over. Variable so tests can
// shrink it; production uses 20 minutes.
var taskRunDeadline = 20 * time.Minute

// taskBindReq is the POST /_switch/task request body.
type taskBindReq struct {
	Class         string `json:"class"`
	Effort        string `json:"effort"`
	Session       string `json:"session"`
	ParentHarness string `json:"parent_harness"`
	Prime         bool   `json:"prime,omitempty"`
}

// taskMemberSpec is the typed member instruction returned on bind / walk.
// Never carries shell commands, flags, or prompts.
type taskMemberSpec struct {
	Harness string  `json:"harness"`
	Account *string `json:"account"`
	Class   *string `json:"class,omitempty"`
	Model   *string `json:"model"`
	Effort  string  `json:"effort"`
	Mode    string  `json:"mode"`
}

// taskBindResp is the 201 response to POST /_switch/task.
type taskBindResp struct {
	Run       string         `json:"run"`
	Member    taskMemberSpec `json:"member"`
	Prime     bool           `json:"prime,omitempty"`
	DeadlineS int            `json:"deadline_s"`
	Why       string         `json:"why"`
}

// taskReportReq is the POST /_switch/task/<run> request body.
type taskReportReq struct {
	Status     string          `json:"status"`
	Exit       int             `json:"exit"`
	Stdout     string          `json:"stdout"`
	StderrTail string          `json:"stderr_tail"`
	UsageRaw   json.RawMessage `json:"usage_raw"`
	DurationS  float64         `json:"duration_s"`
}

// taskReportResp is the 200 response to POST /_switch/task/<run>.
type taskReportResp struct {
	Outcome   string          `json:"outcome"` // "done" | "walk" | "failed"
	Response  string          `json:"response,omitempty"`
	Run       string          `json:"run,omitempty"`
	Member    *taskMemberSpec `json:"member,omitempty"`
	DeadlineS int             `json:"deadline_s,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Why       string          `json:"why"`
}

// harnessOutcome is what a harnessAdapter extracts from a raw task report.
type harnessOutcome struct {
	response string
	tokens   *servedTokens
	model    string
	windows  map[string]checkWindow
	// refusal is non-nil when the harness did not succeed.
	refusal *refusal
	// reason is the operator-readable failure line when refusal != nil.
	reason string
}

// harnessAdapter interprets one harness's raw CLI output and usage probe.
type harnessAdapter interface {
	ID() string
	ParseReport(req taskReportReq, m classMemberPref, prime bool) harnessOutcome
}

var (
	harnessAdaptersMu sync.RWMutex
	harnessAdapters   = map[string]harnessAdapter{}
)

func registerHarnessAdapter(a harnessAdapter) {
	harnessAdaptersMu.Lock()
	defer harnessAdaptersMu.Unlock()
	harnessAdapters[a.ID()] = a
}

func getHarnessAdapter(id string) (harnessAdapter, bool) {
	harnessAdaptersMu.RLock()
	defer harnessAdaptersMu.RUnlock()
	a, ok := harnessAdapters[id]
	return a, ok
}

// taskRun holds one in-flight bound task run between bind and report.
type taskRun struct {
	id            string
	tenantID      string
	className     string
	consumer      string
	session       string
	parentHarness string
	effort        string
	prime         bool
	rungIndex     int
	triedIDs      map[string]bool
	member        classMemberPref
	account       string // resolved account for reporting (may be "" for class-backed)
	why           string
	started       time.Time
	deadline      time.Time
	closed        bool
	closeReason   string
}

var taskRuns = struct {
	mu   sync.Mutex
	runs map[string]*taskRun
}{runs: map[string]*taskRun{}}

func newTaskRunID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "tr_" + hex.EncodeToString(b[:])
}

func resetTaskRuns() {
	taskRuns.mu.Lock()
	taskRuns.runs = map[string]*taskRun{}
	taskRuns.mu.Unlock()
}

// taskMemberCheck evaluates one harness member against the tenant's live
// standings and refusal records. Returns (account, check, ok).
func (tn *tenant) taskMemberCheck(m classMemberPref, classes map[string]classPref, routes map[string]routePref, pots map[string]potSettings, ledger *checkLedger, staleMax float64, now time.Time) (string, dialCheck, bool) {
	nowS := unixSeconds(now)
	if m.Class != "" {
		target, ok := classes[m.Class]
		if !ok || (target.RequestKind != "" && target.RequestKind != "chat") {
			return "", dialCheck{}, false
		}
		var bestAcct string
		var best dialCheck
		have := false
		for _, tm := range target.Members {
			rt, ok := routes[tm.Route]
			if !ok {
				continue
			}
			for _, acct := range rt.Accounts {
				st := tn.standingFor(acct, now)
				c := evalDialCheck(rt.routePolicy, acct, st, pots, ledger, staleMax, nowS, checkRequest{})
				if !have || checkLess(c, best) {
					bestAcct, best, have = acct, c, true
				}
			}
		}
		return bestAcct, best, have
	}
	if m.Account == "" {
		return "", dialCheck{}, false
	}
	rt, ok := routes[m.Route]
	var pol routePolicy
	if ok {
		pol = rt.routePolicy
	} else {
		pol = routePolicy{ID: m.Route, Scope: m.Model}
	}
	st := tn.standingFor(m.Account, now)
	if st == nil {
		return m.Account, dialCheck{Check: checkNo, Reason: "unknown", Basis: "unknown"}, true
	}
	return m.Account, evalDialCheck(pol, m.Account, st, pots, ledger, staleMax, nowS, checkRequest{}), true
}

func makeTaskMemberSpec(m classMemberPref, effort string) taskMemberSpec {
	spec := taskMemberSpec{
		Harness: m.Harness,
		Mode:    m.Mode,
		Effort:  "",
	}
	if m.Effort {
		spec.Effort = effort
	}
	if m.Account != "" {
		a := m.Account
		spec.Account = &a
	}
	if m.Class != "" {
		c := m.Class
		spec.Class = &c
	}
	if m.Model != "" {
		md := m.Model
		spec.Model = &md
	}
	return spec
}

func taskWhyLine(className string, m classMemberPref, acct string, c dialCheck, prime bool, walkFrom string) string {
	target := m.Harness
	if m.Class != "" {
		target += " on " + m.Class
	} else if m.Account != "" {
		target += " on " + m.Account
	}
	if prime {
		return fmt.Sprintf("task:%s prime %s", className, target)
	}
	base := fmt.Sprintf("task:%s -> %s", className, target)
	if acct != "" && m.Class != "" {
		base += " (" + acct + ")"
	}
	if c.Check != "" {
		base += " [" + c.String() + "]"
	}
	if walkFrom != "" {
		base += "; walked from " + walkFrom
	}
	return base
}

func (tn *tenant) taskUnavailableBody(cls classPref, routes map[string]routePref, pots map[string]potSettings, ledger *checkLedger, now time.Time) map[string]any {
	nowS := unixSeconds(now)
	var uRoutes []unavailRoute
	checks := map[string]map[string]dialCheck{}
	standings := map[string]map[string]*acctStanding{}
	for _, m := range cls.Members {
		rt, ok := routes[m.Route]
		if !ok || len(rt.Accounts) == 0 {
			continue
		}
		uRoutes = append(uRoutes, unavailRoute{policy: rt.routePolicy, accounts: rt.Accounts})
		checks[rt.ID] = map[string]dialCheck{}
		standings[rt.ID] = map[string]*acctStanding{}
		for _, acct := range rt.Accounts {
			st := tn.standingFor(acct, now)
			standings[rt.ID][acct] = st
			checks[rt.ID][acct] = evalDialCheck(rt.routePolicy, acct, st, pots, ledger, tn.prefStaleMax(), nowS, checkRequest{})
		}
	}
	if body := unavailableBody(uRoutes, checks, standings, nowS, pots, ledger); body != nil {
		b, _ := json.Marshal(body)
		var out map[string]any
		_ = json.Unmarshal(b, &out)
		if out != nil {
			out["error"] = "class_unavailable"
			return out
		}
	}
	return map[string]any{
		"error":   "class_unavailable",
		"message": fmt.Sprintf("task class %q has no available member", cls.Display),
		"members": []any{},
		"options": []any{},
	}
}

func (tn *tenant) prefStaleMax() float64 {
	tn.pref.mu.RLock()
	defer tn.pref.mu.RUnlock()
	if tn.pref.staleMax > 0 {
		return tn.pref.staleMax
	}
	return 1800
}

// bindTask walks the task class's members in priority order and creates a
// tracked run in taskRuns, or returns an HTTP status + JSON body on refusal.
func (tn *tenant) bindTask(req taskBindReq, startIndex int, tried map[string]bool, walkFrom string, now time.Time) (int, any, *taskRun) {
	className := strings.TrimSpace(req.Class)
	if className == "" {
		return http.StatusBadRequest, map[string]any{"error": "class is required"}, nil
	}
	tn.pref.mu.RLock()
	cls, ok := tn.pref.classes[className]
	if !ok {
		tn.pref.mu.RUnlock()
		return http.StatusNotFound, map[string]any{"error": fmt.Sprintf("unknown class %q", className)}, nil
	}
	if cls.RequestKind != modalityTask {
		tn.pref.mu.RUnlock()
		return http.StatusUnprocessableEntity, map[string]any{
			"error": fmt.Sprintf("class %q is a %s class, not a task class", className, defaultString(cls.RequestKind, "chat")),
		}, nil
	}
	classes := make(map[string]classPref, len(tn.pref.classes))
	for k, v := range tn.pref.classes {
		classes[k] = v
	}
	routes := make(map[string]routePref, len(tn.pref.routes))
	for k, v := range tn.pref.routes {
		routes[k] = v
	}
	pots := make(map[string]potSettings, len(tn.pref.pots))
	for k, v := range tn.pref.pots {
		pots[k] = v
	}
	staleMax := tn.pref.staleMax
	if staleMax <= 0 {
		staleMax = 1800
	}
	tn.pref.mu.RUnlock()
	ledger := tn.ledgerView(unixSeconds(now))

	members := slices.Clone(cls.Members)
	sort.SliceStable(members, func(i, j int) bool { return members[i].Priority < members[j].Priority })

	for idx := startIndex; idx < len(members); idx++ {
		m := members[idx]
		if m.Kind != kindHarness {
			continue
		}
		if tried != nil && tried[m.ID] {
			continue
		}
		if _, hasAdapter := getHarnessAdapter(m.Harness); !hasAdapter {
			continue
		}
		if req.Prime {
			// --prime targets the first account-backed (report-only) harness
			// member even when its standing is as_of == nil (no/unknown).
			if m.Account == "" {
				continue
			}
			why := taskWhyLine(className, m, m.Account, dialCheck{}, true, "")
			run := tn.createTaskRun(req, className, cls.Consumer, idx, tried, m, m.Account, why, now)
			return http.StatusCreated, taskBindResp{
				Run:       run.id,
				Member:    makeTaskMemberSpec(m, req.Effort),
				Prime:     true,
				DeadlineS: int(taskRunDeadline.Seconds()),
				Why:       why,
			}, run
		}
		acct, chk, ok := tn.taskMemberCheck(m, classes, routes, pots, ledger, staleMax, now)
		if !ok || chk.no() {
			continue
		}
		why := taskWhyLine(className, m, acct, chk, false, walkFrom)
		run := tn.createTaskRun(req, className, cls.Consumer, idx, tried, m, acct, why, now)
		return http.StatusCreated, taskBindResp{
			Run:       run.id,
			Member:    makeTaskMemberSpec(m, req.Effort),
			DeadlineS: int(taskRunDeadline.Seconds()),
			Why:       why,
		}, run
	}

	if req.Prime {
		return http.StatusUnprocessableEntity, map[string]any{
			"error": fmt.Sprintf("task class %q has no account-backed harness member to prime", className),
		}, nil
	}
	return http.StatusConflict, tn.taskUnavailableBody(cls, routes, pots, ledger, now), nil
}

func (tn *tenant) createTaskRun(req taskBindReq, className, consumer string, idx int, prevTried map[string]bool, m classMemberPref, acct, why string, now time.Time) *taskRun {
	tried := map[string]bool{m.ID: true}
	for k, v := range prevTried {
		if v {
			tried[k] = true
		}
	}
	run := &taskRun{
		id:            newTaskRunID(),
		tenantID:      tn.id,
		className:     className,
		consumer:      consumer,
		session:       strings.TrimSpace(req.Session),
		parentHarness: strings.TrimSpace(req.ParentHarness),
		effort:        strings.TrimSpace(req.Effort),
		prime:         req.Prime,
		rungIndex:     idx,
		triedIDs:      tried,
		member:        m,
		account:       acct,
		why:           why,
		started:       now,
		deadline:      now.Add(taskRunDeadline),
	}
	taskRuns.mu.Lock()
	reapExpiredTaskRunsLocked(now)
	taskRuns.runs[run.id] = run
	taskRuns.mu.Unlock()

	if eventsArmed() {
		publish(tn.id, "task_bound", map[string]any{
			"run":            run.id,
			"class":          run.className,
			"session":        run.session,
			"parent_harness": run.parentHarness,
			"harness":        m.Harness,
			"member":         m.ID,
			"account":        acct,
			"model":          m.Model,
			"mode":           m.Mode,
			"effort":         run.effort,
			"prime":          run.prime,
			"why":            why,
		})
	}
	return run
}

func reapExpiredTaskRunsLocked(now time.Time) {
	for id, r := range taskRuns.runs {
		if !r.closed && now.After(r.deadline) {
			r.closed = true
			r.closeReason = "timeout"
			if eventsArmed() {
				publish(r.tenantID, "task_reported", map[string]any{
					"run":            r.id,
					"class":          r.className,
					"session":        r.session,
					"parent_harness": r.parentHarness,
					"harness":        r.member.Harness,
					"member":         r.member.ID,
					"account":        r.account,
					"outcome":        "failed",
					"reason":         "timeout",
				})
			}
		}
		// Keep closed runs for 1 hour so late reports receive 410 run_over
		// instead of 404, then drop them.
		if r.closed && now.After(r.deadline.Add(time.Hour)) {
			delete(taskRuns.runs, id)
		}
	}
}

// reportTask closes a bound run, emits readings / refusals / served events,
// and either completes, walks to the next rung, or fails.
func (tn *tenant) reportTask(runID string, req taskReportReq, now time.Time) (int, any) {
	taskRuns.mu.Lock()
	reapExpiredTaskRunsLocked(now)
	run, ok := taskRuns.runs[runID]
	if !ok || run.tenantID != tn.id {
		taskRuns.mu.Unlock()
		return http.StatusNotFound, map[string]any{"error": fmt.Sprintf("unknown run %q", runID)}
	}
	if run.closed {
		why := run.closeReason
		taskRuns.mu.Unlock()
		return http.StatusGone, map[string]any{
			"error":   "run_over",
			"message": fmt.Sprintf("run %q is already closed (%s)", runID, defaultString(why, "reported")),
		}
	}
	run.closed = true
	run.closeReason = "reported"
	taskRuns.mu.Unlock()

	adapter, ok := getHarnessAdapter(run.member.Harness)
	if !ok {
		return http.StatusInternalServerError, map[string]any{
			"error": fmt.Sprintf("no adapter registered for harness %q", run.member.Harness),
		}
	}

	outcome := adapter.ParseReport(req, run.member, run.prime)

	// 1. Report any usage_raw window readings to the brain (and local overlay).
	var hr headerReading
	if len(outcome.windows) > 0 && run.account != "" {
		hr = headerReading{asOf: now, windows: outcome.windows}
		tn.recMu.Lock()
		tn.readings[run.account] = hr
		tn.recMu.Unlock()
		tn.reportHeaderReading(run.account, hr)
	}

	// 2. Report served usage tokens for account-backed runs (Claude Code runs
	// already report served events on each model call through the proxy).
	if outcome.tokens != nil && run.account != "" && run.member.Class == "" {
		sel := run.className
		mem := run.member.ID
		mdl := outcome.model
		if mdl == "" {
			mdl = run.member.Model
		}
		if mdl == "" {
			mdl = run.member.Harness
		}
		readAt := unixSeconds(now)
		headAt := unixSeconds(run.started)
		if headAt > readAt {
			headAt = readAt
		}
		stdSpeed := "standard"
		var whyPtr *string
		if outcome.refusal != nil {
			whyPtr = strOrNil(defaultString(outcome.reason, "task_failed"))
		}
		var readings map[string]servedReading
		if len(hr.windows) > 0 {
			readings = servedReadings(hr)
		}
		ev := servedEvent{
			id:        newTaskRunID(),
			account:   run.account,
			readAt:    readAt,
			headAt:    headAt,
			readings:  readings,
			consumer:  strOrNil(run.consumer),
			selection: &sel,
			member:    &mem,
			model:     &mdl,
			speed:     &stdSpeed,
			tokens:    *outcome.tokens,
			complete:  outcome.refusal == nil,
			why:       whyPtr,
		}
		tn.reportServedEvent(ev)
	}

	// 3. Success path.
	if outcome.refusal == nil {
		if eventsArmed() {
			publish(tn.id, "task_reported", map[string]any{
				"run":            run.id,
				"class":          run.className,
				"session":        run.session,
				"parent_harness": run.parentHarness,
				"harness":        run.member.Harness,
				"member":         run.member.ID,
				"account":        run.account,
				"outcome":        "done",
				"duration_s":     req.DurationS,
				"prime":          run.prime,
			})
		}
		return http.StatusOK, taskReportResp{
			Outcome:  "done",
			Response: outcome.response,
			Why:      run.why,
		}
	}

	// 4. Refusal path: record spent/throttled refusals on account-backed members.
	ref := *outcome.refusal
	if run.account != "" && run.member.Class == "" && ref.records() {
		kind, what := tn.recordRefusal(run.account, ref, nil)
		log.Printf("task[%s] run=%s harness=%s account=%s refusal=%s(%s): %s",
			run.className, run.id, run.member.Harness, run.account, kind, what, outcome.reason)
	}

	// Non-walkable refusal (e.g. invalid request) or --prime: fail outright.
	walkable := !run.prime && (ref.class == refSpent || ref.class == refThrottled || ref.class == refDegraded || ref.class == refWrongMember)
	if !walkable {
		if eventsArmed() {
			publish(tn.id, "task_reported", map[string]any{
				"run":            run.id,
				"class":          run.className,
				"session":        run.session,
				"parent_harness": run.parentHarness,
				"harness":        run.member.Harness,
				"member":         run.member.ID,
				"account":        run.account,
				"outcome":        "failed",
				"refusal":        ref.class,
				"reason":         outcome.reason,
				"duration_s":     req.DurationS,
			})
		}
		return http.StatusOK, taskReportResp{
			Outcome: "failed",
			Reason:  outcome.reason,
			Why:     run.why,
		}
	}

	// Walkable refusal: try the next rung in priority order (never retrying triedIDs).
	nextStatus, nextBody, nextRun := tn.bindTask(taskBindReq{
		Class:         run.className,
		Effort:        run.effort,
		Session:       run.session,
		ParentHarness: run.parentHarness,
	}, run.rungIndex+1, run.triedIDs, fmt.Sprintf("%s (%s)", run.member.ID, ref.class), now)

	if nextStatus == http.StatusCreated && nextRun != nil {
		if eventsArmed() {
			publish(tn.id, "task_reported", map[string]any{
				"run":            run.id,
				"class":          run.className,
				"session":        run.session,
				"parent_harness": run.parentHarness,
				"harness":        run.member.Harness,
				"member":         run.member.ID,
				"account":        run.account,
				"outcome":        "walk",
				"next_run":       nextRun.id,
				"refusal":        ref.class,
				"reason":         outcome.reason,
				"duration_s":     req.DurationS,
			})
		}
		br := nextBody.(taskBindResp)
		mem := br.Member
		return http.StatusOK, taskReportResp{
			Outcome:   "walk",
			Run:       br.Run,
			Member:    &mem,
			DeadlineS: br.DeadlineS,
			Why:       br.Why,
		}
	}

	// Nothing left to walk.
	if eventsArmed() {
		publish(tn.id, "task_reported", map[string]any{
			"run":            run.id,
			"class":          run.className,
			"session":        run.session,
			"parent_harness": run.parentHarness,
			"harness":        run.member.Harness,
			"member":         run.member.ID,
			"account":        run.account,
			"outcome":        "failed",
			"refusal":        ref.class,
			"reason":         outcome.reason,
			"duration_s":     req.DurationS,
		})
	}
	if nextStatus == http.StatusConflict && ref.class == refSpent {
		return http.StatusConflict, nextBody
	}
	return http.StatusOK, taskReportResp{
		Outcome: "failed",
		Reason:  outcome.reason,
		Why:     run.why,
	}
}

func defaultString(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

func intPtr(v int) *int {
	return &v
}
