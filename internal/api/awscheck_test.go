package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/catdevman/sfn-local/internal/awscheck"
	"github.com/catdevman/sfn-local/internal/connection"
	"github.com/catdevman/sfn-local/internal/sdk"
)

// TestAWSRecordings runs each scenario that cmd/awsrecord recorded against
// this server and lists every difference. A scenario without a recording is
// skipped. Record with: go run ./cmd/awsrecord
//
// AWSCHECK_LOCAL_DIR=<dir> runs every scenario and also writes this server's
// normalized answers there, for reading next to the recordings.
func TestAWSRecordings(t *testing.T) {
	dir := filepath.Join("..", "awscheck", "testdata")
	dump := os.Getenv("AWSCHECK_LOCAL_DIR")
	for _, sc := range awscheck.Scenarios {
		t.Run(sc.Name, func(t *testing.T) {
			var want any
			text, err := os.ReadFile(filepath.Join(dir, sc.Name+".json"))
			switch {
			case os.IsNotExist(err) && dump == "":
				t.Skip("no recording; run go run ./cmd/awsrecord")
			case os.IsNotExist(err):
			case err != nil:
				t.Fatal(err)
			default:
				if err := json.Unmarshal(text, &want); err != nil {
					t.Fatal(err)
				}
			}
			env := localEnv(t)
			doc, err := sc.Run(context.Background(), env)
			if err != nil {
				t.Fatal(err)
			}
			got, err := awscheck.Canonical(env.Normalize(doc))
			if err != nil {
				t.Fatal(err)
			}
			if dump != "" {
				out, _ := json.MarshalIndent(got, "", "  ")
				if err := os.WriteFile(filepath.Join(dump, sc.Name+".json"), append(out, '\n'), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if want == nil {
				return
			}
			if diffs := awscheck.Diff(awscheck.LoosenFor(sc.Name, want), awscheck.LoosenFor(sc.Name, got)); len(diffs) > 0 {
				t.Errorf("%d differences from AWS:\n%s", len(diffs), strings.Join(diffs, "\n"))
			}
		})
	}
}

// localEnv serves this server over HTTP, with an in-memory S3, a fake that
// answers Lambda, SSM, and Secrets Manager with not-found errors, and the
// recording fakes for the optimized integrations.
func localEnv(t *testing.T) *awscheck.Env {
	s := newService()
	surface, err := LoadSurface()
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(&Server{Handlers: s, Surface: surface, Profile: ProfileSmithy, Log: io.Discard})
	t.Cleanup(api.Close)
	store := httptest.NewServer(&memS3{objects: map[string][]byte{}, pageMax: 1000})
	t.Cleanup(store.Close)
	missing := httptest.NewServer(http.HandlerFunc(fakeServices))
	t.Cleanup(missing.Close)
	services := httptest.NewServer(newRecordingServices())
	t.Cleanup(services.Close)
	gateway := httptest.NewServer(http.HandlerFunc(recordingAPI))
	t.Cleanup(gateway.Close)
	s.Runner.SDK = sdk.New(sdk.Config{Region: "us-east-1", AccessKeyID: "local", SecretAccessKey: "local", Endpoints: map[string]string{
		"s3": store.URL, "sfn": api.URL, "lambda": missing.URL, "ssm": missing.URL, "secretsmanager": missing.URL,
		"dynamodb": services.URL, "sqs": services.URL, "sns": services.URL, "eventbridge": services.URL, "ecs": services.URL,
	}})
	s.Runner.LambdaEndpoint = missing.URL
	s.Runner.APIGatewayEndpoint = gateway.URL
	s.Runner.SyncPoll = 5 * time.Millisecond
	integrations, scrub := httpConnections(t, s)
	creds := credentials.NewStaticCredentialsProvider("local", "local", "")
	return &awscheck.Env{
		SFN: sfn.New(sfn.Options{Region: "us-east-1", Credentials: creds, BaseEndpoint: aws.String(api.URL), HTTPClient: unprefixed{}}),
		S3: s3.New(s3.Options{Region: "us-east-1", Credentials: creds, BaseEndpoint: aws.String(store.URL), UsePathStyle: true,
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired}),
		Account: "123456789012", Region: "us-east-1", RoleARN: roleARN,
		Bucket: "sfnlocal-check-local-123456789012", Prefix: checkPrefix,
		Integrations: integrations, Scrub: scrub,
		Poll: 5 * time.Millisecond, Timeout: 10 * time.Second, Function: echoFunction,
	}
}

// httpConnections serves httpEcho over HTTPS, as the recorder's function URL
// is, writes the http-invoke connections to a connections file, and returns
// the integrations and scrub map that name them. The runner's HTTP client
// trusts the echo server's certificate.
func httpConnections(t *testing.T, s *Service) (*awscheck.IntegrationEnv, map[string]string) {
	echo := httptest.NewTLSServer(http.HandlerFunc(httpEcho))
	t.Cleanup(echo.Close)
	s.Runner.HTTPClient = echo.Client()
	in := *localIntegrations
	in.HTTPEndpoint = echo.URL + "/"
	arn := func(kind string) string {
		return "arn:aws:events:us-east-1:123456789012:connection/" + checkPrefix + kind + "/4d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a"
	}
	in.APIKeyConnection, in.BasicConnection, in.OAuthConnection = arn("apiKey"), arn("basic"), arn("oauth")
	file := map[string]awscheck.Connection{}
	for kind, spec := range awscheck.Connections(in.HTTPEndpoint) {
		file[arn(kind)] = spec
	}
	text, err := json.Marshal(map[string]any{"Connections": file})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "connections.json")
	if err := os.WriteFile(path, text, 0o644); err != nil {
		t.Fatal(err)
	}
	s.Runner.Connections = &connection.Resolver{Path: path, SDK: s.Runner.SDK, HTTPClient: echo.Client()}
	scrub := map[string]string{strings.TrimPrefix(echo.URL, "https://"): "<http-host>"}
	for k, v := range localScrub {
		scrub[k] = v
	}
	return &in, scrub
}

// unprefixed sends StartSyncExecution's sync-<host> requests to <host>.
// The SDK adds the prefix even to an IP address.
type unprefixed struct{}

func (unprefixed) Do(r *http.Request) (*http.Response, error) {
	r.URL.Host = strings.TrimPrefix(r.URL.Host, "sync-")
	r.Host = ""
	return http.DefaultClient.Do(r)
}

// echoFunction is the one Lambda function fakeServices runs.
const echoFunction = "sfnlocal-check-local-fn"

// fakeServices runs echoFunction, which returns {"echo": <event>} as the
// recorder's function does, and answers every other Lambda, SSM, and Secrets
// Manager call the way each service reports a missing resource. Only the
// error code and status matter there: Loosen drops the message.
func fakeServices(w http.ResponseWriter, r *http.Request) {
	switch target := r.Header.Get("X-Amz-Target"); {
	case strings.HasPrefix(target, "AmazonSSM."):
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"__type":"ParameterNotFound"}`)
	case strings.HasPrefix(target, "secretsmanager."):
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"__type":"ResourceNotFoundException","message":"Secrets Manager can't find the specified secret."}`)
	case strings.Contains(r.URL.Path, "/functions/"+echoFunction+"/invocations"):
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Amz-Executed-Version", "$LATEST")
		w.Header().Set("X-Amzn-Requestid", "6f1e2d3c-4b5a-4987-8a6b-5c4d3e2f1a0b")
		io.WriteString(w, `{"echo":`+string(body)+`}`)
	default:
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/2015-03-31/functions/"), "/invocations")
		w.Header().Set("X-Amzn-ErrorType", "ResourceNotFoundException")
		w.Header().Set("X-Amzn-Requestid", "0b1c2d3e-4f50-4617-8293-a4b5c6d7e8f9")
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"Type":"User","Message":"Function not found: arn:aws:lambda:us-east-1:123456789012:function:`+name+`:$LATEST"}`)
	}
}
