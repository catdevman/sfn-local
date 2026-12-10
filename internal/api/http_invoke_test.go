package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/catdevman/sfn-local/internal/asl"
	"github.com/catdevman/sfn-local/internal/connection"
	"github.com/catdevman/sfn-local/internal/store"
)

const httpConnARN = "arn:aws:events:us-east-1:123456789012:connection/local/4d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a"

// httpService runs h behind the http:invoke connection httpConnARN, a BASIC
// connection with no invocation parameters.
func httpService(t *testing.T, h http.HandlerFunc) (*Service, string) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "connections.json")
	if err := os.WriteFile(path, []byte(`{"Connections":{"local":{"AuthorizationType":"BASIC","AuthParameters":{"BasicAuthParameters":{"Username":"u","Password":"p"}}}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s := newService()
	s.Runner.Region = "us-east-1"
	s.Runner.Connections = &connection.Resolver{Path: path}
	return s, srv.URL
}

func httpMachine(params string) string {
	return `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::http:invoke","Parameters":` + params + `,"End":true}}}`
}

func httpParams(endpoint, method, extra string) string {
	return `{"ApiEndpoint":"` + endpoint + `","Method":"` + method + `","Authentication":{"ConnectionArn":"` + httpConnARN + `"}` + extra + `}`
}

func TestHTTPInvokeBodies(t *testing.T) {
	var got *http.Request
	var gotBody string
	s, url := httpService(t, func(w http.ResponseWriter, r *http.Request) {
		got = r
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"ok":true}`)
	})
	for _, c := range []struct {
		name, extra, body, contentType string
	}{
		// Not recorded: a string without Content-Type.
		{"string", `,"RequestBody":"raw"`, "raw", "text/plain; charset=UTF-8"},
		{"list", `,"RequestBody":[1,{"b":null}]`, `[1,{"b":null}]`, "application/json; charset=UTF-8"},
		{"bool", `,"RequestBody":true`, "true", "*/*; charset=UTF-8"},
		{"null", `,"RequestBody":null`, "", ""},
		{"none", ``, "", ""},
		{"form null", `,"RequestBody":{"a":null,"b":2.5},"Transform":{"RequestBodyEncoding":"URL_ENCODED"}`, "a=&b=2.5", "application/x-www-form-urlencoded"},
		{"form default indices", `,"RequestBody":{"l":[{"k":"v"}]},"Transform":{"RequestBodyEncoding":"URL_ENCODED"}`, "l%5B0%5D%5Bk%5D=v", "application/x-www-form-urlencoded"},
	} {
		ex := runMachine(t, s, "http-"+strings.ReplaceAll(c.name, " ", "-"), httpMachine(httpParams(url+"/p", "POST", c.extra)), "run", `{}`)
		if ex.Status != store.ExecSucceeded {
			t.Fatalf("%s: %s %s %s", c.name, ex.Status, ex.Error, ex.Cause)
		}
		if gotBody != c.body || got.Header.Get("Content-Type") != c.contentType {
			t.Errorf("%s: body %q, Content-Type %q", c.name, gotBody, got.Header.Get("Content-Type"))
		}
		if got.Header.Get("Authorization") != "Basic dTpw" || got.Header.Get("Range") != "bytes=0-262144" ||
			got.Header.Get("User-Agent") != "Amazon|StepFunctions|HttpInvoke|us-east-1" || got.Header.Get("Accept-Encoding") != "" {
			t.Errorf("%s: headers %v", c.name, got.Header)
		}
	}
}

func TestHTTPInvokeFailures(t *testing.T) {
	big := strings.Repeat("x", 262145)
	s, url := httpService(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/big":
			io.WriteString(w, big)
		case "/teapot":
			w.WriteHeader(http.StatusTeapot)
		}
	})
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	for _, c := range []struct {
		name, params, err, cause string
	}{
		{"status", httpParams(url+"/teapot", "GET", ""), "States.Http.StatusCode.418", "I'm a teapot"},
		{"too big", httpParams(url+"/big", "GET", ""), "States.DataLimitExceeded", "The HTTP response exceeded the maximum size of 262144 bytes."},
		{"refused", httpParams(closed.URL, "GET", ""), "States.Http.Socket", ""},
		{"merge", strings.Replace(httpParams(url, "POST", `,"RequestBody":"x"`), httpConnARN, strings.Replace(httpConnARN, "/local/", "/withbody/", 1), 1), "States.Runtime", ""},
		{"unresolved", strings.Replace(httpParams(url, "GET", ""), "/local/", "/elsewhere/", 1), "States.Runtime", ""},
	} {
		if c.name == "merge" {
			path := s.Runner.Connections.Path
			if err := os.WriteFile(path, []byte(`{"Connections":{"local":{"AuthorizationType":"BASIC","AuthParameters":{"BasicAuthParameters":{"Username":"u","Password":"p"}}},
				"withbody":{"AuthorizationType":"BASIC","AuthParameters":{"BasicAuthParameters":{"Username":"u","Password":"p"},
					"InvocationHttpParameters":{"BodyParameters":[{"Key":"k","Value":"v"}]}}}}}`), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		ex := runMachine(t, s, "http-"+strings.ReplaceAll(c.name, " ", "-"), httpMachine(c.params), "run", `{}`)
		if ex.Status != store.ExecFailed || ex.Error != c.err || (c.cause != "" && ex.Cause != c.cause) {
			t.Errorf("%s: %s %s %s", c.name, ex.Status, ex.Error, ex.Cause)
		}
		switch c.name {
		case "merge":
			if ex.Cause != "Cannot merge connection body authorization parameters with request body." {
				t.Errorf("merge cause %q", ex.Cause)
			}
		case "unresolved":
			if !strings.Contains(ex.Cause, "SFN_CONNECTIONS_CONFIG") {
				t.Errorf("unresolved cause %q", ex.Cause)
			}
		}
	}
}

func TestHTTPInvokeParameters(t *testing.T) {
	s, url := httpService(t, func(w http.ResponseWriter, r *http.Request) {})
	for name, params := range map[string]string{
		"no auth":      `{"ApiEndpoint":"` + url + `","Method":"GET"}`,
		"method":       httpParams(url, "TRACE", ""),
		"scheme":       httpParams("ftp://example.test", "GET", ""),
		"query":        httpParams(url+"/p?x=1", "GET", ""),
		"unknown":      httpParams(url, "GET", `,"Stage":"prod"`),
		"header list":  httpParams(url, "GET", `,"Headers":{"X-A":["1"]}`),
		"query number": httpParams(url, "GET", `,"QueryParameters":{"n":1}`),
		"encoding":     httpParams(url, "POST", `,"Transform":{"RequestBodyEncoding":"GZIP"}`),
		"array format": httpParams(url, "POST", `,"Transform":{"RequestBodyEncoding":"URL_ENCODED","RequestEncodingOptions":{"ArrayFormat":"PIPES"}}`),
		"form string":  httpParams(url, "POST", `,"RequestBody":"a=1","Transform":{"RequestBodyEncoding":"URL_ENCODED"}`),
	} {
		def := httpMachine(params)
		if name == "query" {
			// A literal query is refused at create time, so build it at run time.
			def = httpMachine(`{"ApiEndpoint.$":"$.url","Method":"GET","Authentication":{"ConnectionArn":"` + httpConnARN + `"}}`)
		}
		ex := runMachine(t, s, "http-"+strings.ReplaceAll(name, " ", "-"), def, "run", `{"url":"`+url+`/p?x=1"}`)
		if ex.Status != store.ExecFailed || ex.Error != "States.Runtime" || !strings.HasPrefix(ex.Cause, "invalid http:invoke parameters: ") {
			t.Errorf("%s: %s %s %s", name, ex.Status, ex.Error, ex.Cause)
		}
	}
}

// TestHTTPInvokeEndpointQueryRefused matches the create-time message the
// http-invoke recording run got from AWS.
func TestHTTPInvokeEndpointQueryRefused(t *testing.T) {
	_, err := asl.Validate(`{"StartAt":"QueryInURL","States":{"QueryInURL":{"Type":"Task","Resource":"arn:aws:states:::http:invoke",
		"Parameters":{"ApiEndpoint":"https://example.test/echo?x=1","Method":"GET","Authentication":{"ConnectionArn":"` + httpConnARN + `"}},"End":true}}}`)
	want := "SCHEMA_VALIDATION_FAILED: The value for the 'ApiEndpoint' field must not contain query parameters at /States/QueryInURL/Parameters"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want %s", err, want)
	}
}
