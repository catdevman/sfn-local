package exec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/catdevman/sfn-local/internal/connection"
)

const httpTask = "arn:aws:states:::http:invoke"

var httpMethods = map[string]bool{
	"GET": true, "POST": true, "PUT": true, "DELETE": true, "PATCH": true, "HEAD": true, "OPTIONS": true,
}

var arrayFormats = map[string]bool{"BRACKETS": true, "COMMAS": true, "REPEAT": true, "INDICES": true}

// httpRequest is http:invoke's parameters, checked.
type httpRequest struct {
	endpoint, method, connection string
	headers                      [][2]string
	query                        [][2]string
	body                         any
	hasBody                      bool
	urlEncoded                   bool
	arrayFormat                  string
}

func httpParamErr(format string, args ...any) *taskFailure {
	return &taskFailure{Name: "States.Runtime", Cause: "invalid http:invoke parameters: " + fmt.Sprintf(format, args...)}
}

func parseHTTPRequest(raw string) (httpRequest, *taskFailure) {
	var req httpRequest
	doc, err := parseJSON(raw)
	obj, ok := doc.(map[string]any)
	if err != nil || !ok {
		return req, httpParamErr("expected a JSON object")
	}
	known := map[string]bool{"ApiEndpoint": true, "Method": true, "Authentication": true, "Headers": true,
		"QueryParameters": true, "RequestBody": true, "Transform": true}
	for k := range obj {
		if !known[k] {
			return req, httpParamErr("unknown field %q", k)
		}
	}
	req.endpoint, _ = obj["ApiEndpoint"].(string)
	u, err := url.Parse(req.endpoint)
	if req.endpoint == "" || err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return req, httpParamErr("ApiEndpoint must be an http or https URL")
	}
	if u.RawQuery != "" || strings.Contains(req.endpoint, "?") {
		return req, httpParamErr("The value for the 'ApiEndpoint' field must not contain query parameters")
	}
	req.method, _ = obj["Method"].(string)
	if !httpMethods[req.method] {
		return req, httpParamErr("Method must be one of GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS")
	}
	auth, _ := obj["Authentication"].(map[string]any)
	req.connection, _ = auth["ConnectionArn"].(string)
	if req.connection == "" {
		return req, httpParamErr("Authentication.ConnectionArn is required")
	}
	var tf *taskFailure
	if req.headers, tf = stringPairs(obj, "Headers"); tf != nil {
		return req, tf
	}
	if req.query, tf = stringPairs(obj, "QueryParameters"); tf != nil {
		return req, tf
	}
	req.body, req.hasBody = obj["RequestBody"]
	req.arrayFormat = "INDICES"
	if v, ok := obj["Transform"]; ok && v != nil {
		t, ok := v.(map[string]any)
		if !ok {
			return req, httpParamErr("Transform must be an object")
		}
		switch t["RequestBodyEncoding"] {
		case nil, "NONE":
		case "URL_ENCODED":
			req.urlEncoded = true
		default:
			return req, httpParamErr("Transform.RequestBodyEncoding must be NONE or URL_ENCODED")
		}
		if opts, ok := t["RequestEncodingOptions"].(map[string]any); ok {
			if f, ok := opts["ArrayFormat"].(string); ok {
				if !arrayFormats[f] {
					return req, httpParamErr("Transform.RequestEncodingOptions.ArrayFormat must be BRACKETS, COMMAS, REPEAT, or INDICES")
				}
				req.arrayFormat = f
			}
		}
	}
	if req.urlEncoded && req.hasBody && req.body != nil {
		if _, ok := req.body.(map[string]any); !ok {
			return req, httpParamErr("a URL_ENCODED RequestBody must be an object")
		}
	}
	return req, nil
}

// stringPairs reads a member that maps names to strings, sorted by name. The
// parameters reach the runner as an object, so their order in the definition,
// which AWS keeps for query parameters, is not known here.
func stringPairs(obj map[string]any, member string) ([][2]string, *taskFailure) {
	v, ok := obj[member]
	if !ok || v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, httpParamErr("%s must be an object whose values are strings", member)
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([][2]string, 0, len(m))
	for _, name := range names {
		s, ok := m[name].(string)
		if !ok {
			return nil, httpParamErr("%s.%s must be a string", member, name)
		}
		out = append(out, [2]string{name, s})
	}
	return out, nil
}

// errMergeBody is AWS's failure for a body that is not an object when the
// connection adds body parameters.
var errMergeBody = &taskFailure{Name: "States.Runtime", Cause: "Cannot merge connection body authorization parameters with request body."}

// httpBody builds the request body and its default Content-Type, as the
// http-invoke recording shows: an object body is JSON with the connection's
// body parameters merged in, keys sorted; a string is sent as it is; another
// value is its JSON text; a URL_ENCODED body is a form with the connection's
// parameters after the task's. With no RequestBody, the connection's body
// parameters alone are a JSON object.
func httpBody(req httpRequest, conn []connection.Param) (string, string, bool, *taskFailure) {
	body := req.body
	if body == nil && len(conn) == 0 {
		return "", "", false, nil
	}
	if req.urlEncoded {
		obj, _ := body.(map[string]any)
		form := formEncode(obj, req.arrayFormat)
		for _, p := range conn {
			form = appendForm(form, connection.QueryEscape(p.Key), p.Value)
		}
		return form, "application/x-www-form-urlencoded", true, nil
	}
	switch b := body.(type) {
	case nil:
		merged := map[string]any{}
		for _, p := range conn {
			merged[p.Key] = p.Value
		}
		text, err := compactValue(merged)
		if err != nil {
			return "", "", false, &taskFailure{Name: "States.Runtime", Cause: err.Error()}
		}
		return text, "*/*; charset=UTF-8", true, nil
	case map[string]any:
		merged := make(map[string]any, len(b)+len(conn))
		for k, v := range b {
			merged[k] = v
		}
		for _, p := range conn {
			merged[p.Key] = p.Value
		}
		text, err := compactValue(merged)
		if err != nil {
			return "", "", false, &taskFailure{Name: "States.Runtime", Cause: err.Error()}
		}
		return text, "application/json; charset=UTF-8", true, nil
	default:
		if len(conn) > 0 {
			return "", "", false, errMergeBody
		}
		if s, ok := b.(string); ok {
			// Not recorded: the Content-Type of a string body sent without one.
			return s, "text/plain; charset=UTF-8", true, nil
		}
		text, err := compactValue(b)
		if err != nil {
			return "", "", false, &taskFailure{Name: "States.Runtime", Cause: err.Error()}
		}
		ct := "*/*; charset=UTF-8"
		if _, isList := b.([]any); isList {
			ct = "application/json; charset=UTF-8"
		}
		return text, ct, true, nil
	}
}

// formEncode writes obj as a form, keys sorted, as the http-invoke recording
// shows: a nested object is name[key]=value, and a list follows format.
func formEncode(obj map[string]any, format string) string {
	var form string
	var walk func(name string, v any)
	walk = func(name string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for _, k := range sortedKeys(x) {
				walk(name+"["+k+"]", x[k])
			}
		case []any:
			switch format {
			case "COMMAS":
				parts := make([]string, len(x))
				for i, item := range x {
					parts[i] = formScalar(item)
				}
				form = appendForm(form, connection.QueryEscape(name), strings.Join(parts, ","))
			case "REPEAT":
				for _, item := range x {
					walk(name, item)
				}
			case "BRACKETS":
				for _, item := range x {
					walk(name+"[]", item)
				}
			default:
				for i, item := range x {
					walk(name+"["+strconv.Itoa(i)+"]", item)
				}
			}
		default:
			form = appendForm(form, connection.QueryEscape(name), formScalar(x))
		}
	}
	for _, k := range sortedKeys(obj) {
		walk(k, obj[k])
	}
	return form
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// formScalar is a form value. Not recorded: null is empty.
func formScalar(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	default:
		text, _ := compactValue(x)
		return text
	}
}

// appendForm adds an escaped name and an unescaped value.
func appendForm(form, name, value string) string {
	kv := name + "=" + connection.QueryEscape(value)
	if form == "" {
		return kv
	}
	return form + "&" + kv
}

// invokeHTTP runs http:invoke. The connection's credentials and invocation
// parameters are added, and the request carries the Range and User-Agent
// headers AWS sends. A 2xx reply is {Headers, ResponseBody, StatusCode,
// StatusText}. Any other status fails as States.Http.StatusCode.<status>
// with the status text as the cause.
func (r *Runner) invokeHTTP(callCtx, parent context.Context, raw string, taskWins bool) (string, *taskFailure) {
	req, tf := parseHTTPRequest(raw)
	if tf != nil {
		return "", tf
	}
	auth, err := r.Connections.Auth(callCtx, req.connection)
	if err != nil {
		var ce *connection.Error
		if errors.As(err, &ce) {
			return "", &taskFailure{Name: ce.Name, Cause: ce.Cause}
		}
		return "", transportFailure(err, parent, callCtx, taskWins, "States.Runtime")
	}
	query := ""
	add := func(k, v string) {
		if query != "" {
			query += "&"
		}
		query += connection.QueryEscape(k) + "=" + connection.QueryEscape(v)
	}
	for _, kv := range req.query {
		add(kv[0], kv[1])
	}
	for _, p := range auth.Invocation.Query {
		add(p.Key, p.Value)
	}
	target := req.endpoint
	if query != "" {
		target += "?" + query
	}
	text, contentType, hasBody, tf := httpBody(req, auth.Invocation.Body)
	if tf != nil {
		return "", tf
	}
	var body io.Reader
	if hasBody {
		body = strings.NewReader(text)
	}
	httpReq, err := http.NewRequestWithContext(callCtx, req.method, target, body)
	if err != nil {
		return "", &taskFailure{Name: "States.Runtime", Cause: err.Error()}
	}
	for _, kv := range req.headers {
		httpReq.Header.Set(kv[0], kv[1])
	}
	for _, p := range auth.Invocation.Headers {
		httpReq.Header.Set(p.Key, p.Value)
	}
	if auth.Header != "" {
		httpReq.Header.Set(auth.Header, auth.Value)
	}
	if hasBody && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", contentType)
	}
	httpReq.Header.Set("Range", "bytes=0-"+strconv.Itoa(maxPayload))
	httpReq.Header.Set("User-Agent", "Amazon|StepFunctions|HttpInvoke|"+r.Region)
	resp, err := r.httpClient().Do(httpReq)
	if err != nil {
		return "", httpTransportFailure(err, httpReq.URL.Hostname(), parent, callCtx, taskWins)
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(io.LimitReader(resp.Body, maxPayload+1))
	if err != nil {
		return "", httpTransportFailure(err, httpReq.URL.Hostname(), parent, callCtx, taskWins)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", &taskFailure{Name: "States.Http.StatusCode." + strconv.Itoa(resp.StatusCode), Cause: statusText(resp)}
	}
	if len(buf) > maxPayload {
		return "", &taskFailure{Name: "States.DataLimitExceeded", Cause: "The HTTP response exceeded the maximum size of 262144 bytes."}
	}
	headers := map[string]any{}
	for name, values := range resp.Header {
		list := make([]any, len(values))
		for i, v := range values {
			list[i] = v
		}
		headers[name] = list
	}
	out, err := compactValue(map[string]any{
		"Headers":      headers,
		"ResponseBody": responseBody(resp.Header.Get("Content-Type"), buf),
		"StatusCode":   resp.StatusCode,
		"StatusText":   statusText(resp),
	})
	if err != nil {
		return "", &taskFailure{Name: "States.Runtime", Cause: err.Error()}
	}
	return out, nil
}

// httpTransportFailure names a request that got no reply. A host that does
// not resolve is States.Http.IpError, as the http-invoke recording shows.
// Not recorded: any other failure is States.Http.Socket.
func httpTransportFailure(err error, host string, parent, callCtx context.Context, taskWins bool) *taskFailure {
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return &taskFailure{Name: "States.Http.IpError", Cause: "Unable to resolve domain '" + host + "' to IpV4 address."}
	}
	tf := transportFailure(err, parent, callCtx, taskWins, "States.Http.Socket")
	if tf.Name == "States.Http.Socket" {
		tf.Cause = clip(err.Error(), 300)
	}
	return tf
}
