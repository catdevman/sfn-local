package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/catdevman/sfn-local/internal/awscheck"
	"github.com/catdevman/sfn-local/internal/sdk"
)

// httpPolicy lets http-invoke call HTTPS endpoints through connections, as
// the AWS page "Call HTTPS APIs in Step Functions workflows" lists.
const httpPolicy = `{"Version":"2012-10-17","Statement":[
	{"Effect":"Allow","Action":["states:InvokeHTTPEndpoint"],"Resource":"*"},
	{"Effect":"Allow","Action":["events:RetrieveConnectionCredentials"],"Resource":"*"},
	{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:DescribeSecret"],"Resource":"arn:aws:secretsmanager:*:*:secret:events!connection/*"}]}`

// httpEchoCode is the HTTP echo service http-invoke calls through a function
// URL. awscheck.httpInvoke describes its paths.
const httpEchoCode = `const body = (e) => e.body === undefined ? null : (e.isBase64Encoded ? Buffer.from(e.body, "base64").toString() : e.body);
const json = (status, value) => ({ statusCode: status, headers: { "content-type": "application/json" }, body: JSON.stringify(value) });
const plain = (h) => { const out = {}; for (const [k, v] of Object.entries(h)) if (!k.startsWith("x-amzn-") && !k.startsWith("x-forwarded-")) out[k] = v; return out; };
export const handler = async (event) => {
  const path = event.rawPath, method = event.requestContext.http.method, h = event.headers || {};
  if (path === "/oauth/token") {
    const req = { method, query: event.rawQueryString, headers: plain(h), body: body(event) };
    return json(200, { access_token: Buffer.from(JSON.stringify(req)).toString("base64url"), token_type: "Bearer", expires_in: 3600 });
  }
  if (path === "/text") return { statusCode: 200, headers: { "content-type": "text/plain" }, body: "hello" };
  const status = path.match(/^\/status\/(\d{3})$/);
  if (status) return json(Number(status[1]), { error: "bad" });
  return json(200, { echo: { method, path, query: event.rawQueryString, headers: plain(h), body: body(event) } });
};
`

// httpResources creates the echo service behind a public function URL and an
// API key, a basic, and an OAuth client-credentials connection to it. It
// returns each connection's DescribeConnection answer and the JSON of the
// secret EventBridge keeps for it. scrub gets the function URL's host.
func httpResources(ctx context.Context, cfg aws.Config, iamc *iam.Client, prefix string, in *awscheck.IntegrationEnv, scrub map[string]string) (map[string]any, func(), error) {
	lc, eb, sm := lambda.NewFromConfig(cfg), eventbridge.NewFromConfig(cfg), secretsmanager.NewFromConfig(cfg)
	var steps []func()
	drop := func() {
		for i := len(steps) - 1; i >= 0; i-- {
			steps[i]()
		}
	}
	name, dropFn, err := nodeFunction(ctx, cfg, iamc, prefix+"http-role", prefix+"http", httpEchoCode)
	if dropFn != nil {
		steps = append(steps, dropFn)
	}
	if err != nil {
		return nil, drop, err
	}
	fnURL, err := lc.CreateFunctionUrlConfig(ctx, &lambda.CreateFunctionUrlConfigInput{FunctionName: &name, AuthType: lambdatypes.FunctionUrlAuthTypeNone})
	if err != nil {
		return nil, drop, fmt.Errorf("create function url: %w", err)
	}
	// A public function URL needs both permissions.
	if _, err := lc.AddPermission(ctx, &lambda.AddPermissionInput{FunctionName: &name, StatementId: aws.String("url"),
		Action: aws.String("lambda:InvokeFunctionUrl"), Principal: aws.String("*"), FunctionUrlAuthType: lambdatypes.FunctionUrlAuthTypeNone}); err != nil {
		return nil, drop, fmt.Errorf("add function url permission: %w", err)
	}
	if _, err := lc.AddPermission(ctx, &lambda.AddPermissionInput{FunctionName: &name, StatementId: aws.String("url-invoke"),
		Action: aws.String("lambda:InvokeFunction"), Principal: aws.String("*"), InvokedViaFunctionUrl: aws.Bool(true)}); err != nil {
		return nil, drop, fmt.Errorf("add function invoke permission: %w", err)
	}
	in.HTTPEndpoint = *fnURL.FunctionUrl
	if parsed, err := url.Parse(in.HTTPEndpoint); err == nil {
		scrub[parsed.Host] = "<http-host>"
	}
	// A new function URL takes a little while to answer.
	probe := in.HTTPEndpoint + "text"
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(5 * time.Second) {
		resp, err := http.Get(probe)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			return nil, drop, fmt.Errorf("%s does not answer 200 after 2 minutes", probe)
		}
	}

	// Each connection's arn field, by kind.
	arns := map[string]*string{"apiKey": &in.APIKeyConnection, "basic": &in.BasicConnection, "oauth": &in.OAuthConnection}
	kinds := []string{"apiKey", "basic", "oauth"}
	specs := awscheck.Connections(in.HTTPEndpoint)
	for _, kind := range kinds {
		connName := prefix + kind
		spec := specs[kind]
		// The SDK types have the members' names, which encoding/json matches.
		var auth ebtypes.CreateConnectionAuthRequestParameters
		if err := json.Unmarshal(spec.AuthParameters, &auth); err != nil {
			return nil, drop, fmt.Errorf("%s connection parameters: %w", kind, err)
		}
		out, err := eb.CreateConnection(ctx, &eventbridge.CreateConnectionInput{Name: &connName,
			AuthorizationType: ebtypes.ConnectionAuthorizationType(spec.AuthorizationType), AuthParameters: &auth})
		if err != nil {
			return nil, drop, fmt.Errorf("create %s connection: %w", kind, err)
		}
		*arns[kind] = *out.ConnectionArn
		steps = append(steps, func() {
			if _, err := eb.DeleteConnection(ctx, &eventbridge.DeleteConnectionInput{Name: &connName}); err != nil {
				fmt.Fprintln(os.Stderr, "cleanup: delete connection:", err)
			}
		})
	}
	doc := map[string]any{}
	for _, kind := range kinds {
		connName := prefix + kind
		var desc *eventbridge.DescribeConnectionOutput
		for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(3 * time.Second) {
			desc, err = eb.DescribeConnection(ctx, &eventbridge.DescribeConnectionInput{Name: &connName})
			if err != nil {
				return nil, drop, fmt.Errorf("describe %s connection: %w", kind, err)
			}
			if desc.ConnectionState == ebtypes.ConnectionStateAuthorized {
				break
			}
			if desc.ConnectionState == ebtypes.ConnectionStateDeauthorized || time.Now().After(deadline) {
				return nil, drop, fmt.Errorf("%s connection is %s: %s", kind, desc.ConnectionState, aws.ToString(desc.StateReason))
			}
		}
		entry := map[string]any{}
		if entry["describeConnection"], err = sdk.Plain(desc); err != nil {
			return nil, drop, err
		}
		secret, err := sm.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: desc.SecretArn})
		if err != nil {
			return nil, drop, fmt.Errorf("read the %s connection's secret: %w", kind, err)
		}
		var parsed any
		if err := json.Unmarshal([]byte(aws.ToString(secret.SecretString)), &parsed); err != nil {
			parsed = aws.ToString(secret.SecretString)
		}
		// The echo service's access token is the base64url JSON of the token
		// request. Decoded, it reads and normalizes like the rest.
		if m, ok := parsed.(map[string]any); ok {
			if token, ok := m["access_token"].(string); ok {
				if raw, err := base64.RawURLEncoding.DecodeString(token); err == nil && json.Valid(raw) {
					m["access_token"] = string(raw)
				}
			}
		}
		entry["secret"] = parsed
		entry["secretName"] = aws.ToString(secret.Name)
		doc[kind] = entry
	}
	return doc, drop, nil
}
