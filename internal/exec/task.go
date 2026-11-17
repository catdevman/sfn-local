package exec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/catdevman/sfn-local/internal/asl"
	"github.com/catdevman/sfn-local/internal/jsonpath"
	"github.com/catdevman/sfn-local/internal/mock"
	"github.com/catdevman/sfn-local/internal/sdk"
	"github.com/catdevman/sfn-local/internal/store"
)

const maxRetryDelay = int64(31622400)

// LambdaCall is one direct function invoke.
type LambdaCall struct {
	Function  string
	Qualifier string
	Payload   string
	Endpoint  string
}

// LambdaReply is the Invoke result. Err is a transport failure.
type LambdaReply struct {
	Status        int
	Payload       string
	FunctionError string
	// Headers are the HTTP response headers, which the optimized lambda:invoke
	// result passes through as SdkHttpMetadata.
	Headers http.Header
	Err     error
}

type taskKind int

const (
	kindLambda taskKind = iota
	kindGeneric
	kindActivity
	kindCallback
)

type taskFailure struct {
	Name         string
	Cause        string
	Timeout      bool
	ExecDeadline bool
	Halt         bool
}

type lambdaTarget struct {
	name, qualifier string
}

type taskMeta struct {
	kind     taskKind
	state    string
	resource string
	// shown and resourceType are the resource as history events report it.
	shown        string
	resourceType string
	region       string
	input        string
	timeout      *int64
	heartbeat    *int64
}

type errDoc struct {
	Error string `json:"Error"`
	Cause string `json:"Cause"`
}

func (r *Runner) runTask(ctx context.Context, arn string, st *asl.State, input, effective string, effVal, ctxObj any) (next, output string, terminal, done bool) {
	ex, ok := r.Store.Execution(arn)
	if !ok {
		return "", "", false, true
	}
	machine := mockMachine(ex)
	kind, target, mocked, err := r.classify(ex, st, machine)
	if err != nil {
		r.failCtx(ctx, arn, "States.Runtime", err.Error())
		return "", "", false, true
	}
	if kind == kindActivity || kind == kindCallback {
		return r.runParked(ctx, arn, st, input, effective, effVal, ctxObj, kind)
	}
	meta := taskMeta{
		kind: kind, state: st.Name, resource: st.Resource, shown: shownResource(st.Resource), resourceType: resourceTypeOf(st.Resource),
		region: r.Region, input: effective, heartbeat: st.HeartbeatSeconds,
	}
	if st.Resource == ecsRunTask+".sync" {
		meta.input = withStartedBy(effective)
	}
	retries := 0
	for {
		setRetryCount(ctxObj, retries)
		if r.halt(ctx, arn) {
			return "", "", false, true
		}
		if r.pastDeadline(arn) {
			r.finish(arn, store.ExecTimedOut, "ExecutionTimedOut", "", false, "States.Timeout", "", true, false)
			return "", "", false, true
		}
		seconds, hasTimeout, err := r.timeoutSeconds(ctx, st, effVal, ctxObj)
		if err != nil {
			next, output, terminal, done, again, handled := r.catchQuery(ctx, arn, st, input, ctxObj, err, &retries)
			if handled {
				if again {
					continue
				}
				return next, output, terminal, done
			}
			r.failEval(ctx, arn, err)
			return "", "", false, true
		}
		if st.JSONata && (st.HeartbeatExpr != "" || st.HeartbeatSeconds != nil) {
			hb, hasHB, herr := r.heartbeatSeconds(ctx, st, effVal, ctxObj)
			if herr != nil {
				next, output, terminal, done, again, handled := r.catchQuery(ctx, arn, st, input, ctxObj, herr, &retries)
				if handled {
					if again {
						continue
					}
					return next, output, terminal, done
				}
				r.failEval(ctx, arn, herr)
				return "", "", false, true
			}
			if hasHB && hasTimeout && hb >= seconds {
				r.failCtx(ctx, arn, "States.Runtime", "HeartbeatSeconds must be less than TimeoutSeconds")
				return "", "", false, true
			}
			if hasHB {
				meta.heartbeat = &hb
			}
		}
		if hasTimeout {
			meta.timeout = &seconds
		}
		result, failure := r.oneAttempt(ctx, arn, ex, meta, target, mocked, seconds, hasTimeout)
		if failure == nil {
			return r.completeTask(ctx, arn, st, input, result, ctxObj)
		}
		if failure.Halt {
			if r.halt(ctx, arn) {
				return "", "", false, true
			}
			return "", "", false, true
		}
		if failure.ExecDeadline {
			r.finish(arn, store.ExecTimedOut, "ExecutionTimedOut", "", false, "States.Timeout", "", true, false)
			return "", "", false, true
		}
		if rt, ok := pickRetry(st.Retry, failure.Name); ok {
			n := retries + 1
			if int64(n) <= rt.MaxAttempts {
				if !r.retrySleep(ctx, arn, rt, n) {
					return "", "", false, true
				}
				retries = n
				continue
			}
		}
		if catcher, ok := pickCatch(st.Catch, failure.Name); ok {
			return r.catchTask(ctx, arn, st, input, catcher, failure, ctxObj)
		}
		r.failCtx(ctx, arn, failure.Name, failure.Cause)
		return "", "", false, true
	}
}

func (r *Runner) classify(ex store.Execution, st *asl.State, machine string) (taskKind, lambdaTarget, bool, error) {
	if _, ok := r.stateMock(ex.ARN); ok {
		if isActivityARN(st.Resource) {
			return 0, lambdaTarget{}, false, errors.New("activity state " + st.Name + " cannot be mocked")
		}
		if fn, ok := parseLambdaARN(st.Resource, r.Region, r.Account); ok {
			return kindLambda, fn, true, nil
		}
		return kindGeneric, lambdaTarget{}, true, nil
	}
	if isActivityARN(st.Resource) {
		if ex.MockTest != "" {
			on, err := r.Mocks.Mocked(machine, ex.MockTest, st.Name)
			if err != nil {
				return 0, lambdaTarget{}, false, err
			}
			if on {
				return 0, lambdaTarget{}, false, errors.New("activity state " + st.Name + " cannot be mocked")
			}
		}
		return kindActivity, lambdaTarget{}, false, nil
	}
	if isCallbackResource(st.Resource) {
		if ex.MockTest != "" {
			on, err := r.Mocks.Mocked(machine, ex.MockTest, st.Name)
			if err != nil {
				return 0, lambdaTarget{}, false, err
			}
			if on {
				return kindGeneric, lambdaTarget{}, true, nil
			}
		}
		return kindCallback, lambdaTarget{}, false, nil
	}
	if fn, ok := parseLambdaARN(st.Resource, r.Region, r.Account); ok {
		if ex.MockTest != "" {
			on, err := r.Mocks.Mocked(machine, ex.MockTest, st.Name)
			if err != nil {
				return 0, lambdaTarget{}, false, err
			}
			if on {
				return kindLambda, fn, true, nil
			}
		}
		if r.LambdaEndpoint == "" {
			return 0, lambdaTarget{}, false, r.unsupported(st.Resource)
		}
		return kindLambda, fn, false, nil
	}
	if ex.MockTest != "" {
		on, err := r.Mocks.Mocked(machine, ex.MockTest, st.Name)
		if err != nil {
			return 0, lambdaTarget{}, false, err
		}
		if on {
			return kindGeneric, lambdaTarget{}, true, nil
		}
	}
	if id, action, ok := sdk.ParseResource(st.Resource); ok {
		if !r.SDK.Supports(id, action) {
			return 0, lambdaTarget{}, false, r.unsupported(st.Resource)
		}
		return kindGeneric, lambdaTarget{}, false, nil
	}
	if base, mode, ok := integrationResource(st.Resource); ok {
		if !modeRuns(base, mode) {
			return 0, lambdaTarget{}, false, r.unsupported(st.Resource)
		}
		if !r.integrationReady(base) {
			return 0, lambdaTarget{}, false, r.unsupported(st.Resource)
		}
		return kindGeneric, lambdaTarget{}, false, nil
	}
	return 0, lambdaTarget{}, false, r.unsupported(st.Resource)
}

func (r *Runner) oneAttempt(ctx context.Context, arn string, ex store.Execution, meta taskMeta, target lambdaTarget, mocked bool, seconds int64, hasTimeout bool) (string, *taskFailure) {
	now := r.now()
	fresh, ok := r.Store.Execution(arn)
	if !ok {
		return "", &taskFailure{Halt: true}
	}
	limit := fresh.Deadline
	taskWins := false
	if hasTimeout {
		taskDL := now.Add(time.Duration(seconds) * time.Second)
		if !taskDL.After(limit) {
			limit = taskDL
			taskWins = true
		}
	}
	if !now.Before(limit) {
		if taskWins {
			if !r.emitScheduled(ctx, arn, meta) {
				return "", &taskFailure{Halt: true}
			}
			tf := &taskFailure{Name: "States.Timeout", Timeout: true}
			if !r.emitAttemptEnd(ctx, arn, meta, "", tf) {
				return "", &taskFailure{Halt: true}
			}
			return "", tf
		}
		return "", &taskFailure{ExecDeadline: true}
	}
	if !r.emitScheduled(ctx, arn, meta) {
		return "", &taskFailure{Halt: true}
	}
	callCtx, cancel := context.WithDeadline(ctx, limit)
	defer cancel()
	if !r.emitStarted(ctx, arn, meta) {
		return "", &taskFailure{Halt: true}
	}
	var (
		result string
		tf     *taskFailure
	)
	if mocked {
		result, tf = r.readMock(arn, mockMachine(ex), ex.MockTest, meta.state, meta.kind)
	} else if meta.kind == kindLambda {
		result, tf = r.invokeLambda(callCtx, ctx, target, meta.input, taskWins)
	} else {
		result, tf = r.invokeService(callCtx, ctx, arn, meta, taskWins)
	}
	if tf != nil && tf.Halt {
		return "", tf
	}
	if tf != nil && tf.ExecDeadline {
		return "", tf
	}
	if !r.emitAttemptEnd(ctx, arn, meta, result, tf) {
		return "", &taskFailure{Halt: true}
	}
	return result, tf
}

func (r *Runner) completeTask(ctx context.Context, arn string, st *asl.State, input, result string, ctxObj any) (string, string, bool, bool) {
	resultVal, err := parseJSON(result)
	if err != nil {
		r.failCtx(ctx, arn, "States.Runtime", "task result is not JSON")
		return "", "", false, true
	}
	vars := entryVars(ctx)
	if st.JSONata {
		inputVal, err := parseJSON(input)
		if err != nil {
			r.failEval(ctx, arn, err)
			return "", "", false, true
		}
		text, err := r.commitJSONata(ctx, inputVal, ctxObj, vars, resultVal, true, nil, st.Output, st.HasOutput, st.Assign, st)
		if err != nil {
			return r.failQuery(ctx, arn, st, input, inputVal, ctxObj, err)
		}
		if !r.exit(ctx, arn, st, text) {
			return "", "", false, true
		}
		return transition(st, text)
	}
	assignRoot := resultVal
	if st.HasResultSelector {
		resultVal, result, err = evalSelector(st.ResultSelector, resultVal, ctxObj, vars)
		if err != nil {
			r.failEval(ctx, arn, err)
			return "", "", false, true
		}
	}
	injected, injVal, err := inject(st.ResultPath, input, result, resultVal)
	if err != nil {
		r.failEval(ctx, arn, err)
		return "", "", false, true
	}
	output, _, err := project(st.OutputPath, injected, injVal, ctxObj, vars)
	if err != nil {
		r.failEval(ctx, arn, err)
		return "", "", false, true
	}
	if !r.commitJSONPath(ctx, arn, st, output, st.Assign, assignRoot, ctxObj, vars) {
		return "", "", false, true
	}
	return transition(st, output)
}

func (r *Runner) catchTask(ctx context.Context, arn string, st *asl.State, input string, catcher asl.Catcher, failure *taskFailure, ctxObj any) (string, string, bool, bool) {
	if st.JSONata {
		inputVal, err := parseJSON(input)
		if err != nil {
			r.failEval(ctx, arn, err)
			return "", "", false, true
		}
		return r.finishCatchJSONata(ctx, arn, st, input, catcher, failure, inputVal, ctxObj)
	}
	doc := errDoc{Error: failure.Name, Cause: failure.Cause}
	text, err := marshalDoc(doc)
	if err != nil {
		r.failCtx(ctx, arn, "States.Runtime", err.Error())
		return "", "", false, true
	}
	injected, injVal, err := inject(catcher.ResultPath, input, text, doc)
	if err != nil {
		r.failEval(ctx, arn, err)
		return "", "", false, true
	}
	vars := entryVars(ctx)
	output, _, err := project(st.OutputPath, injected, injVal, ctxObj, vars)
	if err != nil {
		r.failEval(ctx, arn, err)
		return "", "", false, true
	}
	errRoot := map[string]any{"Error": failure.Name, "Cause": failure.Cause}
	if !r.commitJSONPath(ctx, arn, st, output, catcher.Assign, errRoot, ctxObj, vars) {
		return "", "", false, true
	}
	if catcher.Next == "" {
		return "", output, true, false
	}
	return catcher.Next, output, false, false
}

func (r *Runner) retrySleep(ctx context.Context, arn string, rt asl.Retrier, n int) bool {
	if err := r.sleep(ctx, arn, r.retryDelay(rt, n)); err != nil {
		if ctx.Err() != nil && r.halt(ctx, arn) {
			return false
		}
		if errors.Is(err, errDeadline) || r.pastDeadline(arn) {
			r.finish(arn, store.ExecTimedOut, "ExecutionTimedOut", "", false, "States.Timeout", "", true, false)
			return false
		}
		if r.halt(ctx, arn) {
			return false
		}
		r.failCtx(ctx, arn, "States.Runtime", err.Error())
		return false
	}
	if r.halt(ctx, arn) {
		return false
	}
	if r.pastDeadline(arn) {
		r.finish(arn, store.ExecTimedOut, "ExecutionTimedOut", "", false, "States.Timeout", "", true, false)
		return false
	}
	return true
}

func (r *Runner) retryDelay(rt asl.Retrier, n int) time.Duration {
	rate := rt.BackoffRate
	if rate < 1 {
		rate = 2
	}
	raw := float64(rt.IntervalSeconds) * math.Pow(rate, float64(n-1))
	if math.IsNaN(raw) || raw < 0 {
		raw = 0
	}
	candidate := int64(math.Floor(raw))
	if candidate > maxRetryDelay {
		candidate = maxRetryDelay
	}
	if rt.MaxDelaySeconds > 0 && candidate > rt.MaxDelaySeconds {
		candidate = rt.MaxDelaySeconds
	}
	if rt.JitterStrategy == "FULL" {
		candidate = r.fullJitter(candidate)
	}
	return time.Duration(candidate) * time.Second
}

func (r *Runner) fullJitter(max int64) int64 {
	if max <= 0 {
		return 0
	}
	var v int64
	if r.Rand != nil {
		v = r.Rand(max)
	} else {
		v = rand.Int64N(max + 1)
	}
	if v < 0 {
		return 0
	}
	if v > max {
		return max
	}
	return v
}

func (r *Runner) takeAttempt(arn, state string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.attempts == nil {
		r.attempts = map[string]map[string]int{}
	}
	per := r.attempts[arn]
	if per == nil {
		per = map[string]int{}
		r.attempts[arn] = per
	}
	n := per[state]
	per[state] = n + 1
	return n
}

func (r *Runner) clearAttempts(arn string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.attempts, arn)
}

func (r *Runner) emitScheduled(ctx context.Context, arn string, meta taskMeta) bool {
	ev := store.HistoryEvent{Resource: meta.shown, HasResource: meta.shown != ""}
	if meta.kind == kindLambda {
		ev.Type = "LambdaFunctionScheduled"
		ev.Input = meta.input
		ev.HasInput = true
	} else {
		ev.Type = "TaskScheduled"
		ev.ResourceType = meta.resourceType
		ev.HasResourceType = meta.resourceType != ""
		ev.Region = meta.region
		ev.HasRegion = meta.region != ""
		ev.Parameters = meta.input
		ev.HasParameters = true
		if meta.heartbeat != nil {
			ev.HeartbeatSeconds = *meta.heartbeat
			ev.HasHeartbeat = true
		}
	}
	if meta.timeout != nil {
		ev.TimeoutSeconds = *meta.timeout
		ev.HasTimeout = true
	}
	return r.emit(ctx, arn, ev)
}

func (r *Runner) emitStarted(ctx context.Context, arn string, meta taskMeta) bool {
	ev := store.HistoryEvent{}
	if meta.kind == kindLambda {
		ev.Type = "LambdaFunctionStarted"
	} else {
		ev.Type = "TaskStarted"
		ev.Resource = meta.shown
		ev.HasResource = meta.shown != ""
		ev.ResourceType = meta.resourceType
		ev.HasResourceType = meta.resourceType != ""
	}
	return r.emit(ctx, arn, ev)
}

func (r *Runner) emitAttemptEnd(ctx context.Context, arn string, meta taskMeta, result string, tf *taskFailure) bool {
	ev := store.HistoryEvent{}
	if tf == nil {
		if meta.kind == kindLambda {
			ev.Type = "LambdaFunctionSucceeded"
		} else {
			ev.Type = "TaskSucceeded"
			ev.Resource = meta.shown
			ev.HasResource = meta.shown != ""
			ev.ResourceType = meta.resourceType
			ev.HasResourceType = meta.resourceType != ""
		}
		ev.Output = result
		ev.HasOutput = true
		return r.emit(ctx, arn, ev)
	}
	if meta.kind == kindLambda {
		if tf.Timeout {
			ev.Type = "LambdaFunctionTimedOut"
		} else {
			ev.Type = "LambdaFunctionFailed"
		}
	} else {
		ev.Resource = meta.shown
		ev.HasResource = meta.shown != ""
		ev.ResourceType = meta.resourceType
		ev.HasResourceType = meta.resourceType != ""
		// A start that fails is TaskFailed, not TaskSubmitFailed, as the
		// task-tokens and ecs-sync recordings show.
		if tf.Timeout {
			ev.Type = "TaskTimedOut"
		} else {
			ev.Type = "TaskFailed"
		}
	}
	ev.Error = tf.Name
	ev.HasError = tf.Name != ""
	ev.Cause = tf.Cause
	ev.HasCause = tf.Cause != ""
	return r.emit(ctx, arn, ev)
}

func (r *Runner) emit(ctx context.Context, arn string, ev store.HistoryEvent) bool {
	_, ok := r.emitID(ctx, arn, ev)
	return ok
}

// emitID is emit, and it returns the new event's id.
func (r *Runner) emitID(ctx context.Context, arn string, ev store.HistoryEvent) (int64, bool) {
	stampParent(ctx, &ev)
	ev.Time = r.now()
	id, err := r.Store.AppendID(arn, ev)
	if err != nil {
		r.onAppendErr(arn, err)
		return 0, false
	}
	r.log(arn, ev.Name, ev.Type, store.ExecRunning, "")
	return id, true
}

func (r *Runner) invokeLambda(callCtx, parent context.Context, target lambdaTarget, payload string, taskWins bool) (string, *taskFailure) {
	call := LambdaCall{Function: target.name, Qualifier: target.qualifier, Payload: payload, Endpoint: r.LambdaEndpoint}
	var reply LambdaReply
	if r.Invoke != nil {
		reply = r.Invoke(callCtx, call)
	} else {
		reply = httpInvoke(callCtx, r.httpClient(), call)
	}
	if reply.Err != nil {
		if parent.Err() != nil {
			return "", &taskFailure{Halt: true}
		}
		if errors.Is(reply.Err, context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			if taskWins {
				return "", &taskFailure{Name: "States.Timeout", Timeout: true}
			}
			return "", &taskFailure{ExecDeadline: true}
		}
		return "", &taskFailure{Name: "Lambda.ServiceException", Cause: reply.Err.Error()}
	}
	if reply.Status < 200 || reply.Status > 299 {
		return "", lambdaStatusFailure(reply)
	}
	if reply.FunctionError != "" {
		return "", functionErrorFailure(reply.Payload)
	}
	if len(reply.Payload) > maxPayload {
		return "", &taskFailure{Name: "States.DataLimitExceeded", Cause: "The Lambda payload exceeded the maximum size of 262144 bytes."}
	}
	parsed, err := parseJSON(reply.Payload)
	if err != nil {
		return "", &taskFailure{Name: "States.Runtime", Cause: "Lambda payload is not JSON"}
	}
	text, err := compactValue(parsed)
	if err != nil {
		return "", &taskFailure{Name: "States.Runtime", Cause: err.Error()}
	}
	return text, nil
}

// lambdaStatusFailure names a Lambda API error as AWS does, in the AWS SDK
// for Java v1 message shape: Lambda.<code>, and "<message> (Service:
// AWSLambda; Status Code: 404; Error Code: <code>; Request ID: <id>)".
func lambdaStatusFailure(reply LambdaReply) *taskFailure {
	var body struct {
		Message string
		Type    string `json:"__type"`
	}
	_ = json.Unmarshal([]byte(reply.Payload), &body)
	code := reply.Headers.Get("X-Amzn-ErrorType")
	if code == "" {
		code = body.Type
	}
	if i := strings.LastIndexByte(code, '#'); i >= 0 {
		code = code[i+1:]
	}
	code, _, _ = strings.Cut(code, ":")
	if code == "" {
		return &taskFailure{Name: "Lambda.ServiceException", Cause: "Lambda invoke failed with status " + itoa(reply.Status)}
	}
	name := "Lambda." + code
	if !strings.HasSuffix(code, "Exception") {
		name += "Exception"
	}
	id := reply.Headers.Get("X-Amzn-Requestid")
	if id == "" {
		id = "null"
	}
	return &taskFailure{Name: name, Cause: fmt.Sprintf("%s (Service: AWSLambda; Status Code: %d; Error Code: %s; Request ID: %s)", body.Message, reply.Status, code, id)}
}

func httpInvoke(ctx context.Context, client *http.Client, call LambdaCall) LambdaReply {
	endpoint := strings.TrimRight(call.Endpoint, "/")
	u := endpoint + "/2015-03-31/functions/" + url.PathEscape(call.Function) + "/invocations"
	if call.Qualifier != "" {
		u += "?Qualifier=" + url.QueryEscape(call.Qualifier)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(call.Payload))
	if err != nil {
		return LambdaReply{Err: err}
	}
	req.Header.Set("X-Amz-Invocation-Type", "RequestResponse")
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return LambdaReply{Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPayload+1))
	if err != nil {
		return LambdaReply{Err: err}
	}
	return LambdaReply{Status: resp.StatusCode, Payload: string(body), FunctionError: resp.Header.Get("X-Amz-Function-Error"), Headers: resp.Header}
}

func (r *Runner) readMock(arn, machine, test, state string, kind taskKind) (string, *taskFailure) {
	if m, ok := r.stateMock(arn); ok {
		// Advance the attempt counter. The document is the same on every attempt.
		r.takeAttempt(arn, state)
		if m.HasThrow {
			if m.Error == "" {
				return "", &taskFailure{Name: "States.Runtime", Cause: "mock Throw is missing Error"}
			}
			return "", throwFailure(mock.Attempt{Error: m.Error, Cause: m.Cause, HasThrow: true})
		}
		if m.HasResult {
			text, err := compactRaw(m.Result)
			if err != nil {
				return "", asTaskFailure(err)
			}
			return text, nil
		}
		return "", &taskFailure{Name: "States.Runtime", Cause: "mock response is missing Return or Throw"}
	}
	n := r.takeAttempt(arn, state)
	att, err := r.Mocks.Lookup(machine, test, state, n)
	if err != nil {
		if errors.Is(err, mock.StateNotMocked) {
			return "", &taskFailure{Name: "States.Runtime", Cause: "unsupported resource: state " + state + " lost its mock"}
		}
		return "", asTaskFailure(err)
	}
	if att.HasThrow {
		return "", throwFailure(att)
	}
	if kind == kindLambda {
		return interpretLambdaReturn(att.Return)
	}
	text, err := compactRaw(att.Return)
	if err != nil {
		return "", asTaskFailure(err)
	}
	return text, nil
}

func throwFailure(att mock.Attempt) *taskFailure {
	name := att.Error
	timeout := strings.Contains(name, "timeout")
	if timeout {
		name = "States.Timeout"
	}
	return &taskFailure{Name: name, Cause: att.Cause, Timeout: timeout}
}

func interpretLambdaReturn(raw json.RawMessage) (string, *taskFailure) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		text, err := compactRaw(raw)
		if err != nil {
			return "", asTaskFailure(err)
		}
		return text, nil
	}
	if functionErrorSet(obj["FunctionError"]) {
		return "", functionErrorPayload(obj["Payload"])
	}
	if payload, ok := obj["Payload"]; ok {
		text, err := compactRaw(payload)
		if err != nil {
			return "", asTaskFailure(err)
		}
		if len(text) > maxPayload {
			return "", &taskFailure{Name: "States.DataLimitExceeded", Cause: "The Lambda payload exceeded the maximum size of 262144 bytes."}
		}
		return text, nil
	}
	text, err := compactRaw(raw)
	if err != nil {
		return "", asTaskFailure(err)
	}
	return text, nil
}

func functionErrorSet(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null" && s != "false" && s != `""`
}

func functionErrorFailure(payload string) *taskFailure {
	return functionErrorPayload(json.RawMessage(payload))
}

func functionErrorPayload(payload json.RawMessage) *taskFailure {
	name := "Lambda.Unknown"
	cause := ""
	if len(payload) > 0 && string(payload) != "null" {
		var body struct {
			ErrorType    string `json:"errorType"`
			ErrorMessage string `json:"errorMessage"`
		}
		if err := json.Unmarshal(payload, &body); err == nil {
			if body.ErrorType != "" {
				name = body.ErrorType
			}
			cause = body.ErrorMessage
		} else {
			cause = string(payload)
		}
	}
	if strings.Contains(name, "timeout") {
		return &taskFailure{Name: "States.Timeout", Cause: cause, Timeout: true}
	}
	return &taskFailure{Name: name, Cause: cause}
}

func asTaskFailure(err error) *taskFailure {
	if err == nil {
		return nil
	}
	if name, cause, ok := namedFailure(err); ok {
		return &taskFailure{Name: name, Cause: cause, Timeout: name == "States.Timeout"}
	}
	return &taskFailure{Name: "States.Runtime", Cause: err.Error()}
}

func (r *Runner) timeoutSeconds(ctx context.Context, st *asl.State, root, ctxObj any) (int64, bool, error) {
	if st.TimeoutExpr != "" {
		sec, err := r.evalDuration(ctx, st.TimeoutExpr, root, ctxObj, "TimeoutSeconds")
		return sec, err == nil, err
	}
	if st.TimeoutSeconds != nil {
		return *st.TimeoutSeconds, true, nil
	}
	if st.TimeoutSecondsPath == "" {
		return 0, false, nil
	}
	val, found, err := jsonpath.GetBound(st.TimeoutSecondsPath, root, ctxObj, entryVars(ctx))
	if err != nil {
		return 0, false, err
	}
	if !found {
		return 0, false, missingPath(st.TimeoutSecondsPath)
	}
	n, ok := asFloat(val)
	if !ok {
		return 0, false, jsonpath.Runtime("TimeoutSecondsPath must yield a number")
	}
	sec := int64(n)
	if sec < 0 {
		sec = 0
	}
	return sec, true, nil
}

func (r *Runner) heartbeatSeconds(ctx context.Context, st *asl.State, root, ctxObj any) (int64, bool, error) {
	if st.HeartbeatExpr != "" {
		sec, err := r.evalDuration(ctx, st.HeartbeatExpr, root, ctxObj, "HeartbeatSeconds")
		return sec, err == nil, err
	}
	if st.HeartbeatSeconds != nil {
		return *st.HeartbeatSeconds, true, nil
	}
	if st.HeartbeatSecondsPath == "" {
		return 0, false, nil
	}
	val, found, err := jsonpath.GetBound(st.HeartbeatSecondsPath, root, ctxObj, entryVars(ctx))
	if err != nil {
		return 0, false, err
	}
	if !found {
		return 0, false, missingPath(st.HeartbeatSecondsPath)
	}
	n, ok := asFloat(val)
	if !ok {
		return 0, false, jsonpath.Runtime("HeartbeatSecondsPath must yield a number")
	}
	sec := int64(n)
	if sec < 0 {
		sec = 0
	}
	return sec, true, nil
}

func (r *Runner) evalDuration(ctx context.Context, expr string, root, ctxObj any, label string) (int64, error) {
	val, err := r.evalExpr(ctx, label, expr, root, r.bindings(root, ctxObj, entryVars(ctx)))
	if err != nil {
		return 0, err
	}
	return floored(val, label)
}

func pickRetry(list []asl.Retrier, name string) (asl.Retrier, bool) {
	for _, rt := range list {
		if matchesError(rt.ErrorEquals, name) {
			return rt, true
		}
	}
	return asl.Retrier{}, false
}

func pickCatch(list []asl.Catcher, name string) (asl.Catcher, bool) {
	for _, c := range list {
		if matchesError(c.ErrorEquals, name) {
			return c, true
		}
	}
	return asl.Catcher{}, false
}

func matchesError(equals []string, name string) bool {
	for _, item := range equals {
		switch item {
		case "States.ALL":
			return true
		case "States.TaskFailed":
			if name != "States.Timeout" {
				return true
			}
		default:
			if item == name {
				return true
			}
		}
	}
	return false
}

func isActivityARN(resource string) bool {
	parts := strings.Split(resource, ":")
	return len(parts) >= 7 && parts[0] == "arn" && parts[1] == "aws" && parts[2] == "states" && parts[5] == "activity" && parts[6] != ""
}

func isCallbackResource(resource string) bool {
	return strings.HasSuffix(resource, ".waitForTaskToken")
}

func parseLambdaARN(resource, region, account string) (lambdaTarget, bool) {
	parts := strings.Split(resource, ":")
	if len(parts) < 7 || parts[0] != "arn" || parts[1] != "aws" || parts[2] != "lambda" || parts[5] != "function" || parts[6] == "" {
		return lambdaTarget{}, false
	}
	if parts[3] == "" {
		parts[3] = region
	}
	if parts[4] == "" {
		parts[4] = account
	}
	target := lambdaTarget{name: parts[6]}
	if len(parts) >= 8 {
		target.qualifier = parts[7]
	}
	if parts[3] == "" || parts[4] == "" {
		return lambdaTarget{}, false
	}
	return target, true
}

// integrationPrefix starts every optimized and aws-sdk integration resource.
const integrationPrefix = "arn:aws:states:::"

// splitIntegration splits arn:aws:states:::<type>:<action><suffix> into the
// resourceType and resource that AWS history events report, such as
// "aws-sdk:s3" and "getObject", or "sqs" and "sendMessage.waitForTaskToken".
func splitIntegration(resource string) (typ, action string, ok bool) {
	rest, ok := strings.CutPrefix(resource, integrationPrefix)
	if !ok {
		return "", "", false
	}
	suffix := ""
	for _, s := range []string{".sync:2", ".sync", ".waitForTaskToken"} {
		if strings.HasSuffix(rest, s) {
			rest, suffix = strings.TrimSuffix(rest, s), s
			break
		}
	}
	i := strings.LastIndex(rest, ":")
	if i <= 0 {
		return "", "", false
	}
	return rest[:i], rest[i+1:] + suffix, true
}

func resourceTypeOf(resource string) string {
	if typ, _, ok := splitIntegration(resource); ok {
		return typ
	}
	parts := strings.Split(resource, ":")
	if len(parts) >= 3 && parts[0] == "arn" && parts[2] != "" {
		return parts[2]
	}
	return "states"
}

// shownResource is the resource history events report: the action for an
// integration, and the ARN otherwise.
func shownResource(resource string) string {
	if _, action, ok := splitIntegration(resource); ok {
		return action
	}
	return resource
}

func evalSelector(raw []byte, root, ctx any, vars map[string]any) (any, string, error) {
	parsed, err := parseJSON(string(raw))
	if err != nil {
		return nil, "", err
	}
	out, err := jsonpath.ApplyBound(parsed, root, ctx, vars)
	if err != nil {
		return nil, "", err
	}
	text, err := compactValue(out)
	if err != nil {
		return nil, "", err
	}
	if len(text) > maxPayload {
		return nil, "", jsonpath.DataLimit("The ResultSelector payload exceeded the maximum size of 262144 bytes.")
	}
	return out, text, nil
}

func marshalDoc(doc errDoc) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return "", err
	}
	return string(bytes.TrimSpace(buf.Bytes())), nil
}

func itoa(n int) string {
	return strconv.Itoa(n)
}
