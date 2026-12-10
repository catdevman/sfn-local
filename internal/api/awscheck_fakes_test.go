package api

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/catdevman/sfn-local/internal/awscheck"
)

// The resources recordingServices and recordingAPI stand in for, named the way
// cmd/awsrecord names its own.
const (
	checkPrefix  = "sfnlocal-check-local-"
	checkAPIHost = "abc123defg.execute-api.us-east-1.amazonaws.com"
)

// localIntegrations is the IntegrationEnv the replay fakes answer for.
var localIntegrations = &awscheck.IntegrationEnv{
	ECSCluster:        checkPrefix + "cluster",
	ECSTaskDefinition: checkPrefix + "task",
	ECSSubnets:        []string{"subnet-0aaaaaaaaaaaaaaa1", "subnet-0aaaaaaaaaaaaaaa2", "subnet-0aaaaaaaaaaaaaaa3"},
	ECSSecurityGroup:  "sg-0bbbbbbbbbbbbbbb1",
	APIEndpoint:       checkAPIHost,
	APIStage:          "test",
	Table:             checkPrefix + "table",
	QueueURL:          "https://sqs.us-east-1.amazonaws.com/123456789012/" + checkPrefix + "queue",
	TopicARN:          "arn:aws:sns:us-east-1:123456789012:" + checkPrefix + "topic",
}

// localScrub hides the fake network IDs and API id as cmd/awsrecord hides
// the real ones.
var localScrub = map[string]string{
	"subnet-0aaaaaaaaaaaaaaa1": "<subnet>", "subnet-0aaaaaaaaaaaaaaa2": "<subnet>", "subnet-0aaaaaaaaaaaaaaa3": "<subnet>",
	"sg-0bbbbbbbbbbbbbbb1": "<sg>", "vpc-0ccccccccccccccc1": "<vpc>", "abc123defg": "<api>",
}

// recordingServices answers DynamoDB, SQS, SNS, EventBridge, and ECS the way
// AWS does for the sdk-metadata and ecs-sync scenarios: the same members and
// error codes, with values that differ where the scenario's comparison does
// not look. The answers follow the recordings.
type recordingServices struct {
	mu    sync.Mutex
	tasks map[string]*fakeTask
	items map[string]string
}

type fakeTask struct {
	id, startedBy string
	command       []string
	exit          int
	describes     int
	created       time.Time
}

func newRecordingServices() *recordingServices {
	return &recordingServices{tasks: map[string]*fakeTask{}, items: map[string]string{}}
}

func (f *recordingServices) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("x-amzn-RequestId", fakeUUID())
	target := r.Header.Get("X-Amz-Target")
	service, op, _ := strings.Cut(target, ".")
	switch service {
	case "DynamoDB_20120810":
		f.dynamodb(w, op, body)
	case "AmazonSQS":
		f.sqs(w, body)
	case "AWSEvents":
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		if op == "DescribeConnection" {
			// Every connection http-invoke reads from EventBridge is the
			// missing one: the others are in the connections file.
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"__type":"ResourceNotFoundException","message":"Failed to describe the connection(s). Connection does not exist."}`)
			return
		}
		io.WriteString(w, `{"Entries":[{"EventId":"`+fakeUUID()+`"}],"FailedEntryCount":0}`)
	case "AmazonEC2ContainerServiceV20141113":
		f.ecs(w, op, body)
	default:
		f.sns(w, r, body)
	}
}

func (f *recordingServices) dynamodb(w http.ResponseWriter, op string, body []byte) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	var in struct {
		TableName string
		Item      json.RawMessage
	}
	_ = json.Unmarshal(body, &in)
	if in.TableName != localIntegrations.Table {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","message":"Requested resource not found"}`)
		return
	}
	switch op {
	case "PutItem":
		f.items["a"] = string(in.Item)
		io.WriteString(w, `{}`)
	case "GetItem":
		io.WriteString(w, `{"Item":`+f.items["a"]+`}`)
	}
}

func (f *recordingServices) sqs(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	var in struct{ QueueUrl, MessageBody string }
	_ = json.Unmarshal(body, &in)
	if in.QueueUrl != localIntegrations.QueueURL {
		w.Header().Set("x-amzn-query-error", "AWS.SimpleQueueService.NonExistentQueue;Sender")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."}`)
		return
	}
	sum := md5.Sum([]byte(in.MessageBody))
	fmt.Fprintf(w, `{"MD5OfMessageBody":%q,"MessageId":%q}`, hex.EncodeToString(sum[:]), fakeUUID())
}

func (f *recordingServices) sns(w http.ResponseWriter, r *http.Request, body []byte) {
	w.Header().Set("Content-Type", "text/xml")
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	_ = r.ParseForm()
	if r.PostForm.Get("TopicArn") != localIntegrations.TopicARN {
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `<ErrorResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><Error><Type>Sender</Type><Code>NotFound</Code><Message>Topic does not exist</Message></Error><RequestId>`+fakeUUID()+`</RequestId></ErrorResponse>`)
		return
	}
	io.WriteString(w, `<PublishResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><PublishResult><MessageId>`+fakeUUID()+`</MessageId></PublishResult><ResponseMetadata><RequestId>`+fakeUUID()+`</RequestId></ResponseMetadata></PublishResponse>`)
}

// ecs runs each task through PROVISIONING, RUNNING, and STOPPED, one status
// per DescribeTasks call. The container exits 3 when its command says so.
func (f *recordingServices) ecs(w http.ResponseWriter, op string, body []byte) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	var in struct {
		Cluster   string
		Tasks     []string
		StartedBy string
		Overrides struct {
			ContainerOverrides []struct{ Command []string }
		}
	}
	_ = json.Unmarshal(body, &in)
	if !strings.HasSuffix(in.Cluster, localIntegrations.ECSCluster) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"__type":"ClusterNotFoundException","message":"Cluster not found."}`)
		return
	}
	var tasks []any
	switch op {
	case "RunTask":
		t := &fakeTask{id: strings.ReplaceAll(fakeUUID(), "-", ""), startedBy: in.StartedBy, created: time.Now()}
		for _, o := range in.Overrides.ContainerOverrides {
			t.command = o.Command
			if strings.Contains(strings.Join(o.Command, " "), "exit 3") {
				t.exit = 3
			}
		}
		f.tasks[t.id] = t
		tasks = append(tasks, t.describe("PROVISIONING"))
	case "DescribeTasks":
		for _, arn := range in.Tasks {
			t := f.tasks[arn[strings.LastIndexByte(arn, '/')+1:]]
			if t == nil {
				continue
			}
			t.describes++
			status := "RUNNING"
			if t.describes >= 2 {
				status = "STOPPED"
			}
			tasks = append(tasks, t.describe(status))
		}
	case "StopTask":
		io.WriteString(w, `{}`)
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"tasks": tasks, "failures": []any{}})
}

// describe is the task as ECS describes a Fargate task in awsvpc mode, as
// RunTask answers it while PROVISIONING and as DescribeTasks answers after.
func (t *fakeTask) describe(status string) map[string]any {
	const account, region = "123456789012", "us-east-1"
	cluster := "arn:aws:ecs:" + region + ":" + account + ":cluster/" + localIntegrations.ECSCluster
	taskARN := "arn:aws:ecs:" + region + ":" + account + ":task/" + localIntegrations.ECSCluster + "/" + t.id
	at := float64(t.created.UnixMilli()) / 1000
	override := map[string]any{"name": "app"}
	if t.command != nil {
		override["command"] = t.command
	}
	container := map[string]any{
		"containerArn": "arn:aws:ecs:" + region + ":" + account + ":container/" + localIntegrations.ECSCluster + "/" + t.id + "/" + fakeUUID(),
		"taskArn":      taskARN, "name": "app", "image": "public.ecr.aws/docker/library/busybox:stable",
		"lastStatus": status, "networkInterfaces": []any{}, "cpu": "0",
	}
	attachment := map[string]any{"id": fakeUUID(), "type": "ElasticNetworkInterface", "status": "PRECREATED",
		"details": []any{map[string]any{"name": "subnetId", "value": localIntegrations.ECSSubnets[0]}}}
	task := map[string]any{
		"attachments":          []any{attachment},
		"attributes":           []any{map[string]any{"name": "ecs.cpu-architecture", "value": "x86_64"}},
		"availabilityZone":     region + "a",
		"clusterArn":           cluster,
		"containers":           []any{container},
		"cpu":                  "256",
		"createdAt":            at,
		"desiredStatus":        "RUNNING",
		"enableExecuteCommand": false,
		"ephemeralStorage":     map[string]any{"sizeInGiB": 20},
		"group":                "family:" + localIntegrations.ECSTaskDefinition,
		"lastStatus":           status,
		"launchType":           "FARGATE",
		"memory":               "512",
		"overrides":            map[string]any{"containerOverrides": []any{override}, "inferenceAcceleratorOverrides": []any{}},
		"platformVersion":      "1.4.0",
		"tags":                 []any{},
		"taskArn":              taskARN,
		"taskDefinitionArn":    "arn:aws:ecs:" + region + ":" + account + ":task-definition/" + localIntegrations.ECSTaskDefinition + ":1",
		"version":              1,
	}
	if t.startedBy != "" {
		task["startedBy"] = t.startedBy
	}
	if status == "PROVISIONING" {
		// Only RunTask's answer has these, and its container is PENDING.
		container["lastStatus"] = "PENDING"
		task["fargateEphemeralStorage"] = map[string]any{"sizeInGiB": 20}
		task["platformFamily"] = "Linux"
		return task
	}
	attachment["type"] = "eni"
	attachment["status"] = "ATTACHED"
	attachment["details"] = []any{
		map[string]any{"name": "subnetId", "value": localIntegrations.ECSSubnets[0]},
		map[string]any{"name": "networkInterfaceId", "value": "eni-0123456789abcdef0"},
		map[string]any{"name": "macAddress", "value": "0a:1b:2c:3d:4e:5f"},
		map[string]any{"name": "privateDnsName", "value": "ip-172-31-0-10.ec2.internal"},
		map[string]any{"name": "privateIPv4Address", "value": "172.31.0.10"},
	}
	container["networkInterfaces"] = []any{map[string]any{"attachmentId": attachment["id"], "privateIpv4Address": "172.31.0.10"}}
	container["imageDigest"] = "sha256:" + strings.Repeat("ab", 32)
	container["runtimeId"] = t.id + "-1234567890"
	task["connectivity"] = "CONNECTED"
	task["connectivityAt"] = at
	task["pullStartedAt"] = at
	task["pullStoppedAt"] = at
	task["startedAt"] = at
	task["version"] = 3
	if status == "STOPPED" {
		attachment["status"] = "DELETED"
		container["exitCode"] = t.exit
		container["lastStatus"] = "STOPPED"
		task["desiredStatus"] = "STOPPED"
		task["stopCode"] = "EssentialContainerExited"
		task["stoppedReason"] = "Essential container in task exited"
		task["stoppedAt"] = at
		task["stoppingAt"] = at
		task["executionStoppedAt"] = at
		task["version"] = 5
	}
	return task
}

// recordingAPI answers as the REST API cmd/awsrecord deploys, at stage test.
func recordingAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("x-amzn-RequestId", fakeUUID())
	if r.Host != checkAPIHost {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"message":"Forbidden"}`)
		return
	}
	body, _ := io.ReadAll(r.Body)
	// API Gateway's $input.body is {} for a request with no body.
	if len(body) == 0 {
		body = []byte("{}")
	}
	switch r.URL.Path {
	case "/test/echo":
		echo, _ := json.Marshal(map[string]any{"echo": map[string]string{
			"method": r.Method, "path": "/echo", "query": r.URL.Query().Get("q"), "header": r.Header.Get("X-Test"),
			"contentType": r.Header.Get("Content-Type"), "body": string(body),
		}})
		w.Header().Set("Content-Type", "application/json")
		w.Write(echo)
	case "/test/text":
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "hello")
	case "/test/fail":
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":"bad"}`)
	default:
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("x-amzn-ErrorType", "MissingAuthenticationTokenException")
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"message":"Missing Authentication Token"}`)
	}
}

// httpEcho answers as the recorder's HTTP echo function does behind its
// function URL, which lowercases header names, joins repeated values with
// commas, and adds the x-amzn-* and x-forwarded-* headers the function drops.
func httpEcho(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	headers := map[string]string{"host": r.Host}
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amzn-") && !strings.HasPrefix(lower, "x-forwarded-") {
			headers[lower] = strings.Join(values, ",")
		}
	}
	var text any
	if len(body) > 0 {
		text = string(body)
	}
	reply := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(v)
	}
	switch path := r.URL.Path; {
	case path == "/oauth/token":
		req, _ := json.Marshal(struct {
			Method  string            `json:"method"`
			Query   string            `json:"query"`
			Headers map[string]string `json:"headers"`
			Body    any               `json:"body"`
		}{r.Method, r.URL.RawQuery, headers, text})
		reply(http.StatusOK, map[string]any{"access_token": base64.RawURLEncoding.EncodeToString(req), "token_type": "Bearer", "expires_in": 3600})
	case path == "/text":
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "hello")
	case strings.HasPrefix(path, "/status/"):
		code, _ := strconv.Atoi(strings.TrimPrefix(path, "/status/"))
		reply(code, map[string]any{"error": "bad"})
	default:
		reply(http.StatusOK, map[string]any{"echo": map[string]any{"method": r.Method, "path": path, "query": r.URL.RawQuery, "headers": headers, "body": text}})
	}
}

// fakeUUID is a random version 4 UUID.
func fakeUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
