// Package connection resolves the EventBridge connections that HTTP Tasks
// name, and the credentials each request through one carries.
//
// A connection comes from the connections file when it lists the ARN or the
// connection's name. Otherwise it comes from EventBridge DescribeConnection
// and the Secrets Manager secret that names, when both endpoints are set, as
// AWS keeps it. The connections recording shows the secret's layout.
package connection

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/catdevman/sfn-local/internal/sdk"
)

// Authorization types, as EventBridge names them.
const (
	APIKey = "API_KEY"
	Basic  = "BASIC"
	OAuth  = "OAUTH_CLIENT_CREDENTIALS"
)

// Param is one connection header, query, or body parameter.
type Param struct{ Key, Value string }

// HTTPParams are a connection's extra headers, query parameters, and body
// members, in order.
type HTTPParams struct{ Headers, Query, Body []Param }

// Connection is one EventBridge connection with its secret values.
type Connection struct {
	ARN, Type               string
	APIKeyName, APIKeyValue string
	Username, Password      string
	OAuth                   *OAuthParams
	// Invocation is added to every request through the connection.
	Invocation HTTPParams
	// token is an OAuth access token the secret already holds, valid until
	// expires.
	token   string
	expires time.Time
}

// OAuthParams are an OAUTH_CLIENT_CREDENTIALS connection's token request.
type OAuthParams struct {
	Endpoint, Method, ClientID, ClientSecret string
	Params                                   HTTPParams
}

// Error is a resolution failure with the error name the task fails with.
type Error struct{ Name, Cause string }

func (e *Error) Error() string { return e.Name + ": " + e.Cause }

// errNotFound is AWS's failure for a connection EventBridge does not have,
// as the http-invoke recording shows.
var errNotFound = &Error{Name: "Events.ConnectionResource.ResourceNotFound", Cause: "Connection resource not found."}

// Auth is what one request through a connection carries: an authorization
// header, then the connection's invocation parameters.
type Auth struct {
	Header, Value string
	Invocation    HTTPParams
}

// Resolver finds connections and their credentials. The zero value resolves
// nothing.
type Resolver struct {
	// Path is the connections file. Empty or missing means no file.
	Path string
	// SDK reads connections from EventBridge and Secrets Manager when it
	// supports both.
	SDK *sdk.Caller
	// HTTPClient makes OAuth token requests. Nil is http.DefaultClient.
	HTTPClient *http.Client
	// Now overrides the clock for token expiry. Nil is time.Now.
	Now func() time.Time

	file   fileCache
	mu     sync.Mutex
	tokens map[string]token
}

type token struct {
	value   string
	expires time.Time
}

// Auth resolves arn and returns what a request through it carries. An OAuth
// connection's token is fetched, and kept until shortly before it expires.
func (r *Resolver) Auth(ctx context.Context, arn string) (Auth, error) {
	c, err := r.Resolve(ctx, arn)
	if err != nil {
		return Auth{}, err
	}
	auth := Auth{Invocation: c.Invocation}
	switch c.Type {
	case APIKey:
		auth.Header, auth.Value = c.APIKeyName, c.APIKeyValue
	case Basic:
		auth.Header = "Authorization"
		auth.Value = "Basic " + base64.StdEncoding.EncodeToString([]byte(c.Username+":"+c.Password))
	case OAuth:
		tok, err := r.oauthToken(ctx, c)
		if err != nil {
			return Auth{}, err
		}
		auth.Header, auth.Value = "Authorization", "Bearer "+tok
	}
	return auth, nil
}

// Resolve finds arn in the connections file, then in EventBridge.
func (r *Resolver) Resolve(ctx context.Context, arn string) (*Connection, error) {
	name, ok := nameOf(arn)
	if !ok {
		return nil, &Error{Name: "States.Runtime", Cause: "invalid connection ARN: " + arn}
	}
	if r.Path != "" {
		conns, err := r.file.load(r.Path)
		if err != nil {
			return nil, &Error{Name: "States.Runtime", Cause: err.Error()}
		}
		for _, key := range []string{arn, name} {
			if c, ok := conns[key]; ok {
				c.ARN = arn
				return &c, nil
			}
		}
	}
	if !r.SDK.Supports("eventbridge", "describeConnection") || !r.SDK.Supports("secretsmanager", "getSecretValue") {
		where := "no connections file is set"
		if r.Path != "" {
			where = "it is not in " + r.Path
		}
		return nil, &Error{Name: "States.Runtime", Cause: "cannot resolve connection " + arn + ": " + where +
			", and EventBridge and Secrets Manager endpoints are not both set (set SFN_CONNECTIONS_CONFIG, or AWS_ENDPOINT_URL)"}
	}
	return r.fromEventBridge(ctx, arn, name)
}

// nameOf is the connection name in arn:aws:events:<region>:<account>:connection/<name>/<id>.
func nameOf(arn string) (string, bool) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "events" {
		return "", false
	}
	rest, ok := strings.CutPrefix(parts[5], "connection/")
	if !ok {
		return "", false
	}
	name, _, _ := strings.Cut(rest, "/")
	return name, name != ""
}

// fromEventBridge reads a connection as AWS keeps it: DescribeConnection
// names the type and the secret, and the secret holds every value.
func (r *Resolver) fromEventBridge(ctx context.Context, arn, name string) (*Connection, error) {
	params, _ := json.Marshal(map[string]string{"Name": name})
	out, err := r.SDK.Call(ctx, "eventbridge", "describeConnection", params)
	if err != nil {
		var se *sdk.ServiceError
		if errors.As(err, &se) && strings.HasSuffix(se.Name, ".ResourceNotFoundException") {
			return nil, errNotFound
		}
		return nil, &Error{Name: "States.Runtime", Cause: "describe connection " + name + ": " + err.Error()}
	}
	var desc struct{ AuthorizationType, SecretArn string }
	if err := json.Unmarshal([]byte(out), &desc); err != nil || desc.SecretArn == "" {
		return nil, &Error{Name: "States.Runtime", Cause: "connection " + name + " names no secret"}
	}
	params, _ = json.Marshal(map[string]string{"SecretId": desc.SecretArn})
	out, err = r.SDK.Call(ctx, "secretsmanager", "getSecretValue", params)
	if err != nil {
		return nil, &Error{Name: "States.Runtime", Cause: "read the secret of connection " + name + ": " + err.Error()}
	}
	var value struct{ SecretString string }
	if err := json.Unmarshal([]byte(out), &value); err != nil {
		return nil, &Error{Name: "States.Runtime", Cause: "read the secret of connection " + name + ": " + err.Error()}
	}
	c, err := FromSecret(desc.AuthorizationType, value.SecretString)
	if err != nil {
		return nil, &Error{Name: "States.Runtime", Cause: "connection " + name + ": " + err.Error()}
	}
	c.ARN = arn
	return c, nil
}

// secretParams is the snake_case form of HTTPParams in a connection secret.
type secretParams struct {
	Headers []secretParam `json:"header_parameters"`
	Query   []secretParam `json:"query_string_parameters"`
	Body    []secretParam `json:"body_parameters"`
}

type secretParam struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (p *secretParams) params() HTTPParams {
	if p == nil {
		return HTTPParams{}
	}
	conv := func(in []secretParam) []Param {
		out := make([]Param, len(in))
		for i, s := range in {
			out[i] = Param{s.Key, s.Value}
		}
		return out
	}
	return HTTPParams{Headers: conv(p.Headers), Query: conv(p.Query), Body: conv(p.Body)}
}

// FromSecret reads the secret EventBridge keeps for a connection of type typ.
func FromSecret(typ, secret string) (*Connection, error) {
	var s struct {
		APIKeyName    string        `json:"api_key_name"`
		APIKeyValue   string        `json:"api_key_value"`
		Username      string        `json:"username"`
		Password      string        `json:"password"`
		ClientID      string        `json:"client_id"`
		ClientSecret  string        `json:"client_secret"`
		Endpoint      string        `json:"authorization_endpoint"`
		Method        string        `json:"http_method"`
		OAuthParams   *secretParams `json:"oauth_http_parameters"`
		Invocation    *secretParams `json:"invocation_http_parameters"`
		AccessToken   string        `json:"access_token"`
		ExpiresAtUnix int64         `json:"expires_at_epoch"`
	}
	if err := json.Unmarshal([]byte(secret), &s); err != nil {
		return nil, errors.New("the secret is not a JSON object")
	}
	c := &Connection{Type: typ, Invocation: s.Invocation.params()}
	switch typ {
	case APIKey:
		c.APIKeyName, c.APIKeyValue = s.APIKeyName, s.APIKeyValue
	case Basic:
		c.Username, c.Password = s.Username, s.Password
	case OAuth:
		c.OAuth = &OAuthParams{Endpoint: s.Endpoint, Method: s.Method, ClientID: s.ClientID, ClientSecret: s.ClientSecret, Params: s.OAuthParams.params()}
		if s.AccessToken != "" && s.ExpiresAtUnix > 0 {
			c.token, c.expires = s.AccessToken, time.Unix(s.ExpiresAtUnix, 0)
		}
	default:
		return nil, fmt.Errorf("unknown authorization type %q", typ)
	}
	return c, c.check()
}

func (c *Connection) check() error {
	switch c.Type {
	case APIKey:
		if c.APIKeyName == "" || c.APIKeyValue == "" {
			return errors.New("an API_KEY connection needs ApiKeyName and ApiKeyValue")
		}
	case Basic:
		if c.Username == "" || c.Password == "" {
			return errors.New("a BASIC connection needs Username and Password")
		}
	case OAuth:
		o := c.OAuth
		if o == nil || o.Endpoint == "" || o.ClientID == "" || o.ClientSecret == "" {
			return errors.New("an OAUTH_CLIENT_CREDENTIALS connection needs AuthorizationEndpoint, ClientID, and ClientSecret")
		}
		switch o.Method {
		case "GET", "POST", "PUT":
		default:
			return fmt.Errorf("HttpMethod must be GET, POST, or PUT, not %q", o.Method)
		}
	default:
		return fmt.Errorf("unknown authorization type %q", c.Type)
	}
	return nil
}

// tokenSlack refreshes a token this long before it expires.
const tokenSlack = time.Minute

func (r *Resolver) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// oauthToken is a valid access token for c: the one the secret holds, one
// fetched earlier, or a new one.
func (r *Resolver) oauthToken(ctx context.Context, c *Connection) (string, error) {
	now := r.now()
	if c.token != "" && now.Add(tokenSlack).Before(c.expires) {
		return c.token, nil
	}
	r.mu.Lock()
	cached, ok := r.tokens[c.ARN]
	r.mu.Unlock()
	if ok && now.Add(tokenSlack).Before(cached.expires) {
		return cached.value, nil
	}
	tok, err := r.fetchToken(ctx, c.OAuth)
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	if r.tokens == nil {
		r.tokens = map[string]token{}
	}
	r.tokens[c.ARN] = tok
	r.mu.Unlock()
	return tok.value, nil
}

// fetchToken makes the client-credentials request as EventBridge does: the
// OAuth query parameters on the URL, the OAuth headers, and a form body of
// the OAuth body parameters, then client_secret, then client_id. It sends no
// grant_type unless the body parameters do.
func (r *Resolver) fetchToken(ctx context.Context, o *OAuthParams) (token, error) {
	fail := func(format string, args ...any) (token, error) {
		return token{}, &Error{Name: "States.Runtime", Cause: "OAuth token request to " + o.Endpoint + ": " + fmt.Sprintf(format, args...)}
	}
	u, err := url.Parse(o.Endpoint)
	if err != nil {
		return fail("%v", err)
	}
	query := u.RawQuery
	for _, p := range o.Params.Query {
		query = joinQuery(query, p.Key, p.Value)
	}
	form := make([]string, 0, len(o.Params.Body)+2)
	for _, p := range o.Params.Body {
		form = append(form, url.QueryEscape(p.Key)+"="+url.QueryEscape(p.Value))
	}
	form = append(form, "client_secret="+url.QueryEscape(o.ClientSecret), "client_id="+url.QueryEscape(o.ClientID))
	var body io.Reader
	if o.Method == "GET" {
		// Not recorded: a GET token request carries the form in its query.
		for _, kv := range form {
			if query != "" {
				query += "&"
			}
			query += kv
		}
	} else {
		body = strings.NewReader(strings.Join(form, "&"))
	}
	u.RawQuery = query
	req, err := http.NewRequestWithContext(ctx, o.Method, u.String(), body)
	if err != nil {
		return fail("%v", err)
	}
	for _, p := range o.Params.Headers {
		req.Header.Set(p.Key, p.Value)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	client := r.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return fail("%v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fail("%v", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fail("status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var answer struct {
		AccessToken string          `json:"access_token"`
		ExpiresIn   json.RawMessage `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil || answer.AccessToken == "" {
		return fail("the answer has no access_token")
	}
	life := time.Hour
	var seconds float64
	if json.Unmarshal(answer.ExpiresIn, &seconds) == nil && seconds > 0 {
		life = time.Duration(seconds * float64(time.Second))
	}
	return token{value: answer.AccessToken, expires: r.now().Add(life)}, nil
}

// joinQuery appends key=value to a raw query.
func joinQuery(raw, key, value string) string {
	kv := QueryEscape(key) + "=" + QueryEscape(value)
	if raw == "" {
		return kv
	}
	return raw + "&" + kv
}

// QueryEscape escapes a query key or value with spaces as %20, as the
// http-invoke recording shows Step Functions does.
func QueryEscape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}
