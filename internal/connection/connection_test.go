package connection

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/catdevman/sfn-local/internal/sdk"
)

// recorded is internal/awscheck/testdata/connections.json: each connection's
// DescribeConnection answer and the secret EventBridge keeps for it.
func recorded(t *testing.T) map[string]struct {
	Describe struct{ AuthorizationType string } `json:"describeConnection"`
	Secret   json.RawMessage                    `json:"secret"`
} {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "awscheck", "testdata", "connections.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]struct {
		Describe struct{ AuthorizationType string } `json:"describeConnection"`
		Secret   json.RawMessage                    `json:"secret"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestFromRecordedSecrets(t *testing.T) {
	invocation := HTTPParams{
		Headers: []Param{{"X-Conn-Header", "conn-header"}},
		Query:   []Param{{"connq", "conn query"}},
		Body:    []Param{{"connb", "conn-body"}},
	}
	want := map[string]*Connection{
		"apiKey": {Type: APIKey, APIKeyName: "x-api-key", APIKeyValue: "local-api-key-value", Invocation: invocation},
		"basic":  {Type: Basic, Username: "local-user", Password: "local-password"},
		"oauth": {Type: OAuth, OAuth: &OAuthParams{Endpoint: "https://<http-host>/oauth/token", Method: "POST",
			ClientID: "local-client", ClientSecret: "local-client-secret", Params: HTTPParams{
				Headers: []Param{{"X-OAuth-Header", "oauth-header"}},
				Query:   []Param{{"audience", "local"}},
				Body:    []Param{{"scope", "read write"}},
			}}},
	}
	for kind, rec := range recorded(t) {
		got, err := FromSecret(rec.Describe.AuthorizationType, string(rec.Secret))
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		if got.Type == OAuth {
			if got.token == "" || got.expires.IsZero() {
				t.Errorf("oauth: the secret's access token was not kept")
			}
			got.token, got.expires = "", time.Time{}
		}
		if got.Invocation.Headers == nil && len(want[kind].Invocation.Headers) == 0 {
			got.Invocation = HTTPParams{}
		}
		if !reflect.DeepEqual(got, want[kind]) {
			t.Errorf("%s:\n got %+v\nwant %+v", kind, got, want[kind])
		}
	}
}

const testARN = "arn:aws:events:us-east-1:123456789012:connection/stripe/0f1e2d3c-4b5a-4987-8a6b-5c4d3e2f1a0b"

func writeFile(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "connections.json")
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestFileByARNAndName(t *testing.T) {
	path := writeFile(t, `{"Connections":{
		"stripe":{"AuthorizationType":"API_KEY","AuthParameters":{"ApiKeyAuthParameters":{"ApiKeyName":"Authorization","ApiKeyValue":"Bearer sk_test"},
			"InvocationHttpParameters":{"HeaderParameters":[{"Key":"X-A","Value":"1","IsValueSecret":false}]}}},
		"`+testARN+`x":{"AuthorizationType":"BASIC","AuthParameters":{"BasicAuthParameters":{"Username":"u","Password":"p"}}}}}`)
	r := &Resolver{Path: path}
	auth, err := r.Auth(context.Background(), testARN)
	if err != nil {
		t.Fatal(err)
	}
	want := Auth{Header: "Authorization", Value: "Bearer sk_test", Invocation: HTTPParams{Headers: []Param{{"X-A", "1"}}, Query: []Param{}, Body: []Param{}}}
	if !reflect.DeepEqual(auth, want) {
		t.Errorf("by name: got %+v, want %+v", auth, want)
	}
	auth, err = r.Auth(context.Background(), testARN+"x")
	if err != nil {
		t.Fatal(err)
	}
	if auth.Header != "Authorization" || auth.Value != "Basic dTpw" {
		t.Errorf("by ARN: got %+v", auth)
	}
}

func TestFileErrors(t *testing.T) {
	for name, text := range map[string]string{
		"not json":       `{`,
		"missing values": `{"Connections":{"a":{"AuthorizationType":"BASIC","AuthParameters":{"BasicAuthParameters":{"Username":"u"}}}}}`,
		"wrong params":   `{"Connections":{"a":{"AuthorizationType":"API_KEY","AuthParameters":{"BasicAuthParameters":{"Username":"u","Password":"p"}}}}}`,
		"unknown type":   `{"Connections":{"a":{"AuthorizationType":"DIGEST"}}}`,
		"oauth method": `{"Connections":{"a":{"AuthorizationType":"OAUTH_CLIENT_CREDENTIALS","AuthParameters":{"OAuthParameters":{
			"AuthorizationEndpoint":"https://x/token","HttpMethod":"PATCH","ClientParameters":{"ClientID":"c","ClientSecret":"s"}}}}}}`,
	} {
		r := &Resolver{Path: writeFile(t, text)}
		_, err := r.Resolve(context.Background(), testARN)
		var ce *Error
		if !errors.As(err, &ce) || ce.Name != "States.Runtime" || !strings.Contains(ce.Cause, "connections file") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestUnresolvable(t *testing.T) {
	for _, r := range []*Resolver{{}, {Path: filepath.Join(t.TempDir(), "missing.json")}} {
		_, err := r.Resolve(context.Background(), testARN)
		var ce *Error
		if !errors.As(err, &ce) || ce.Name != "States.Runtime" || !strings.Contains(ce.Cause, "SFN_CONNECTIONS_CONFIG") {
			t.Errorf("%q: got %v", r.Path, err)
		}
	}
	_, err := (&Resolver{}).Resolve(context.Background(), "arn:aws:events:us-east-1:123456789012:rule/x")
	if err == nil || !strings.Contains(err.Error(), "invalid connection ARN") {
		t.Errorf("bad ARN: got %v", err)
	}
}

// TestOAuthTokenRequest sends the token request the connections recording
// shows EventBridge sending, and keeps the token until it nearly expires.
func TestOAuthTokenRequest(t *testing.T) {
	var calls atomic.Int32
	var got struct{ method, query, contentType, header, body string }
	token := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		got.method, got.query, got.contentType, got.header, got.body = r.Method, r.URL.RawQuery, r.Header.Get("Content-Type"), r.Header.Get("X-OAuth-Header"), string(body)
		io.WriteString(w, `{"access_token":"tok-`+string(rune('0'+calls.Load()))+`","token_type":"Bearer","expires_in":120}`)
	}))
	defer token.Close()
	path := writeFile(t, `{"Connections":{"stripe":{"AuthorizationType":"OAUTH_CLIENT_CREDENTIALS","AuthParameters":{"OAuthParameters":{
		"AuthorizationEndpoint":"`+token.URL+`/oauth/token","HttpMethod":"POST","ClientParameters":{"ClientID":"local-client","ClientSecret":"local-client-secret"},
		"OAuthHttpParameters":{"BodyParameters":[{"Key":"scope","Value":"read write"}],"HeaderParameters":[{"Key":"X-OAuth-Header","Value":"oauth-header"}],
			"QueryStringParameters":[{"Key":"audience","Value":"local"}]}}}}}}`)
	now := time.Unix(1_800_000_000, 0)
	r := &Resolver{Path: path, Now: func() time.Time { return now }}
	auth, err := r.Auth(context.Background(), testARN)
	if err != nil {
		t.Fatal(err)
	}
	if auth.Header != "Authorization" || auth.Value != "Bearer tok-1" {
		t.Errorf("auth = %+v", auth)
	}
	if got.method != "POST" || got.query != "audience=local" || got.contentType != "application/x-www-form-urlencoded" || got.header != "oauth-header" ||
		got.body != "scope=read+write&client_secret=local-client-secret&client_id=local-client" {
		t.Errorf("token request = %+v", got)
	}
	now = now.Add(30 * time.Second)
	if auth, _ = r.Auth(context.Background(), testARN); auth.Value != "Bearer tok-1" || calls.Load() != 1 {
		t.Errorf("a fresh token was not reused: %+v after %d calls", auth, calls.Load())
	}
	now = now.Add(50 * time.Second)
	if auth, _ = r.Auth(context.Background(), testARN); auth.Value != "Bearer tok-2" || calls.Load() != 2 {
		t.Errorf("a token within a minute of expiry was reused: %+v after %d calls", auth, calls.Load())
	}
}

func TestOAuthTokenFailure(t *testing.T) {
	token := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, `{"error":"invalid_client"}`)
	}))
	defer token.Close()
	path := writeFile(t, `{"Connections":{"stripe":{"AuthorizationType":"OAUTH_CLIENT_CREDENTIALS","AuthParameters":{"OAuthParameters":{
		"AuthorizationEndpoint":"`+token.URL+`","HttpMethod":"POST","ClientParameters":{"ClientID":"c","ClientSecret":"s"}}}}}}`)
	_, err := (&Resolver{Path: path}).Auth(context.Background(), testARN)
	if err == nil || !strings.Contains(err.Error(), "status 401") {
		t.Errorf("got %v", err)
	}
}

// TestFromEventBridge reads a connection as AWS keeps it, from fakes that
// answer with the recorded DescribeConnection type and secret.
func TestFromEventBridge(t *testing.T) {
	rec := recorded(t)
	var secretID string
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var in map[string]string
		_ = json.Unmarshal(body, &in)
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch r.Header.Get("X-Amz-Target") {
		case "AWSEvents.DescribeConnection":
			if in["Name"] != "stripe" {
				w.WriteHeader(http.StatusBadRequest)
				io.WriteString(w, `{"__type":"ResourceNotFoundException","message":"Failed to describe the connection(s). Connection '`+in["Name"]+`' does not exist."}`)
				return
			}
			io.WriteString(w, `{"AuthorizationType":"API_KEY","ConnectionArn":"`+testARN+`","SecretArn":"arn:aws:secretsmanager:us-east-1:123456789012:secret:events!connection/stripe/x-AbCdEf"}`)
		case "secretsmanager.GetSecretValue":
			secretID = in["SecretId"]
			text, _ := json.Marshal(map[string]string{"SecretString": string(rec["apiKey"].Secret)})
			w.Write(text)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer fake.Close()
	caller := sdk.New(sdk.Config{Region: "us-east-1", AccessKeyID: "local", SecretAccessKey: "local",
		Endpoints: map[string]string{"eventbridge": fake.URL, "secretsmanager": fake.URL}})
	r := &Resolver{SDK: caller}
	auth, err := r.Auth(context.Background(), testARN)
	if err != nil {
		t.Fatal(err)
	}
	if auth.Header != "x-api-key" || auth.Value != "local-api-key-value" || len(auth.Invocation.Body) != 1 {
		t.Errorf("auth = %+v", auth)
	}
	if !strings.HasSuffix(secretID, "events!connection/stripe/x-AbCdEf") {
		t.Errorf("read secret %q", secretID)
	}
	missing := strings.Replace(testARN, "/stripe/", "/gone/", 1)
	_, err = r.Resolve(context.Background(), missing)
	var ce *Error
	if !errors.As(err, &ce) || *ce != *errNotFound {
		t.Errorf("missing connection: got %v", err)
	}
}
