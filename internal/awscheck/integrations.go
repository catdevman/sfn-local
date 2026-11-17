package awscheck

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
)

// IntegrationEnv names the resources the optimized-integration scenarios
// call. cmd/awsrecord creates them. Their names start with Env.Prefix, except
// the network ones, which Env.Scrub hides.
type IntegrationEnv struct {
	// ECSCluster and ECSTaskDefinition run a Fargate task whose container,
	// app, exits 0 unless its command is overridden.
	ECSCluster, ECSTaskDefinition string
	// ECSSubnets and ECSSecurityGroup give the task a public IP, so it can
	// pull its image.
	ECSSubnets       []string
	ECSSecurityGroup string
	// APIEndpoint is a REST API host, <id>.execute-api.<region>.amazonaws.com,
	// deployed at stage APIStage. See apigatewayInvoke for its resources.
	APIEndpoint, APIStage string
	// Table has a string hash key pk. QueueURL and TopicARN are a standard
	// queue and topic.
	Table, QueueURL, TopicARN string
}

// catchTo is a Task state that records its result or its error at $.<name>
// and goes on to next.
func catchTo(name, resource, params, next string) string {
	return `"` + name + `":{"Type":"Task","Resource":"arn:aws:states:::` + resource + `","Parameters":` + params + `,
		"Catch":[{"ErrorEquals":["States.ALL"],"ResultPath":"$.` + name + `","Next":"` + next + `"}],"ResultPath":"$.` + name + `","Next":"` + next + `"}`
}

// runAll runs a definition of catchTo states once and returns its
// description and history.
func (e *Env) runAll(ctx context.Context, machine, def string) (map[string]any, error) {
	arn, err := e.machine(ctx, machine, def)
	if err != nil {
		return nil, err
	}
	ex, err := e.run(ctx, arn, "run", `{}`)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{}
	if doc["execution"], err = e.describe(ctx, ex); err != nil {
		return nil, err
	}
	doc["history"], err = e.history(ctx, ex)
	return doc, err
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// ecsSync runs ecs:runTask request-response, runTask.sync with a container
// that exits 0 and one that exits 3, and runTask and runTask.sync on a
// missing cluster. It
// records the RunTask reply with its SDK metadata, the TaskSubmitted output,
// the .sync result, the failure cause, and the Java v1 error cause.
func ecsSync(ctx context.Context, e *Env) (map[string]any, error) {
	in := e.Integrations
	if in == nil || in.ECSCluster == "" {
		return nil, errors.New("ecs-sync needs an ECS cluster")
	}
	subnets, _ := json.Marshal(in.ECSSubnets)
	run := func(cluster, overrides string) string {
		return `{"Cluster":` + quote(cluster) + `,"TaskDefinition":` + quote(in.ECSTaskDefinition) + `,"LaunchType":"FARGATE",
			"NetworkConfiguration":{"AwsvpcConfiguration":{"Subnets":` + string(subnets) + `,"SecurityGroups":[` + quote(in.ECSSecurityGroup) + `],"AssignPublicIp":"ENABLED"}}` + overrides + `}`
	}
	exit3 := `,"Overrides":{"ContainerOverrides":[{"Name":"app","Command":["sh","-c","exit 3"]}]}`
	def := `{"StartAt":"RunTask","States":{` +
		catchTo("RunTask", "ecs:runTask", run(in.ECSCluster, ""), "SyncOk") + `,` +
		catchTo("SyncOk", "ecs:runTask.sync", run(in.ECSCluster, ""), "SyncExit3") + `,` +
		catchTo("SyncExit3", "ecs:runTask.sync", run(in.ECSCluster, exit3), "MissingCluster") + `,` +
		catchTo("MissingCluster", "ecs:runTask", run(e.Prefix+"missing", ""), "SyncMissingCluster") + `,` +
		catchTo("SyncMissingCluster", "ecs:runTask.sync", run(e.Prefix+"missing", ""), "Done") + `,
		"Done":{"Type":"Pass","End":true}}}`
	doc, err := e.runAll(ctx, "ecs-sync", def)
	if err != nil {
		return nil, err
	}
	return scrubECS(doc), nil
}

var ecsVolatile = []struct {
	pattern *regexp.Regexp
	repl    string
}{
	{regexp.MustCompile(`\b[0-9a-f]{32}-\d+\b`), "<runtime>"},
	{regexp.MustCompile(`\b[0-9a-f]{32}\b`), "<task>"},
	{regexp.MustCompile(`sha256:[0-9a-f]{64}`), "<digest>"},
	{regexp.MustCompile(`\beni-[0-9a-f]+\b`), "<eni>"},
	{regexp.MustCompile(`\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`), "<ip>"},
	{regexp.MustCompile(`\b[0-9a-f]{2}(:[0-9a-f]{2}){5}\b`), "<mac>"},
	{regexp.MustCompile(`\bip-[0-9-]+\.[a-z0-9.-]*internal\b`), "<dns>"},
	{regexp.MustCompile(`\b[a-z]{2}-[a-z]+-\d[a-z]\b`), "<az>"},
}

// scrubECS replaces the task IDs, addresses, and zones that differ on every
// run, inside JSON strings too.
func scrubECS(v any) map[string]any {
	var walk func(any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(x))
			for k, val := range x {
				out[k] = walk(val)
			}
			return out
		case []any:
			out := make([]any, len(x))
			for i, val := range x {
				out[i] = walk(val)
			}
			return out
		case string:
			var inner any
			if (strings.HasPrefix(x, "{") || strings.HasPrefix(x, "[")) && json.Unmarshal([]byte(x), &inner) == nil {
				text, _ := json.Marshal(walk(inner))
				return string(text)
			}
			for _, p := range ecsVolatile {
				x = p.pattern.ReplaceAllString(x, p.repl)
			}
			return x
		}
		return v
	}
	m, _ := walk(v).(map[string]any)
	return m
}

// apigatewayInvoke calls a REST API whose stage has three resources: echo,
// a Lambda integration answering {"echo": {...}} with the method, query
// parameter q, header X-Test, Content-Type, and raw body it received; text, a
// mock answering text/plain hello; and fail, a mock answering 400 with
// {"error":"bad"}. A fourth path does not exist, which API Gateway answers
// with 403.
func apigatewayInvoke(ctx context.Context, e *Env) (map[string]any, error) {
	in := e.Integrations
	if in == nil || in.APIEndpoint == "" {
		return nil, errors.New("apigateway-invoke needs a REST API")
	}
	call := func(method, path, extra string) string {
		return `{"ApiEndpoint":` + quote(in.APIEndpoint) + `,"Stage":` + quote(in.APIStage) + `,"Method":"` + method + `","Path":"` + path + `"` + extra + `}`
	}
	def := `{"StartAt":"Get","States":{` +
		catchTo("Get", "apigateway:invoke", call("GET", "echo", `,"QueryParameters":{"q":["1"]},"Headers":{"X-Test":["a"]}`), "PostJson") + `,` +
		catchTo("PostJson", "apigateway:invoke", call("POST", "echo", `,"RequestBody":{"a":1,"gone":null,"nested":{"x":null,"y":"z"}}`), "PostString") + `,` +
		catchTo("PostString", "apigateway:invoke", call("POST", "echo", `,"RequestBody":"raw text","Headers":{"Content-Type":["text/plain"]}`), "Text") + `,` +
		catchTo("Text", "apigateway:invoke", call("GET", "text", ""), "Fail") + `,` +
		catchTo("Fail", "apigateway:invoke", call("GET", "fail", ""), "Missing") + `,` +
		catchTo("Missing", "apigateway:invoke", call("GET", "missing", ""), "Done") + `,
		"Done":{"Type":"Pass","End":true}}}`
	return e.runAll(ctx, "apigateway", def)
}

// sdkMetadata calls DynamoDB, SQS, SNS, and EventBridge once each, and
// DynamoDB, SQS, and SNS once more on a missing resource, for the SDK
// metadata on each result and the Java v1 cause of each error.
func sdkMetadata(ctx context.Context, e *Env) (map[string]any, error) {
	in := e.Integrations
	if in == nil || in.Table == "" {
		return nil, errors.New("sdk-metadata needs a table, a queue, and a topic")
	}
	missing := e.Prefix + "missing"
	missingQueue := in.QueueURL[:strings.LastIndexByte(in.QueueURL, '/')+1] + missing
	missingTopic := in.TopicARN[:strings.LastIndexByte(in.TopicARN, ':')+1] + missing
	def := `{"StartAt":"PutItem","States":{` +
		catchTo("PutItem", "dynamodb:putItem", `{"TableName":`+quote(in.Table)+`,"Item":{"pk":{"S":"a"},"v":{"N":"1"}}}`, "GetItem") + `,` +
		catchTo("GetItem", "dynamodb:getItem", `{"TableName":`+quote(in.Table)+`,"Key":{"pk":{"S":"a"}}}`, "MissingTable") + `,` +
		catchTo("MissingTable", "dynamodb:getItem", `{"TableName":`+quote(missing)+`,"Key":{"pk":{"S":"a"}}}`, "SendMessage") + `,` +
		catchTo("SendMessage", "sqs:sendMessage", `{"QueueUrl":`+quote(in.QueueURL)+`,"MessageBody":{"x":1}}`, "MissingQueue") + `,` +
		catchTo("MissingQueue", "sqs:sendMessage", `{"QueueUrl":`+quote(missingQueue)+`,"MessageBody":"x"}`, "Publish") + `,` +
		catchTo("Publish", "sns:publish", `{"TopicArn":`+quote(in.TopicARN)+`,"Message":"hello"}`, "MissingTopic") + `,` +
		catchTo("MissingTopic", "sns:publish", `{"TopicArn":`+quote(missingTopic)+`,"Message":"x"}`, "PutEvents") + `,` +
		catchTo("PutEvents", "events:putEvents", `{"Entries":[{"Source":`+quote(e.Prefix+"check")+`,"DetailType":"check","Detail":{"x":1}}]}`, "Done") + `,
		"Done":{"Type":"Pass","End":true}}}`
	return e.runAll(ctx, "sdk-metadata", def)
}

// shapeKeep names the members whose values a shaped comparison keeps. Every
// other leaf becomes its JSON type, so a fake service need only answer with
// the same members and types as AWS.
var shapeKeep = map[string]bool{
	"Type": true, "Status": true, "Error": true, "Cause": true, "Name": true, "Id": true, "PreviousEventId": true,
	"Resource": true, "ResourceType": true, "LastStatus": true, "DesiredStatus": true, "StopCode": true,
	"ExitCode": true, "LaunchType": true, "HttpStatusCode": true,
}

// shaped lists the scenarios whose service answers are compared by shape:
// ECS's task descriptions carry too many per-run values to fake exactly.
var shaped = map[string]bool{"ecs-sync": true}

// LoosenFor is Loosen, then the shaped comparison for the scenarios that use
// it.
func LoosenFor(scenario string, v any) any {
	v = Loosen(v)
	if shaped[scenario] {
		v = shape("", v)
	}
	return v
}

func shape(key string, v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = shape(k, val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = shape(key, val)
		}
		return out
	case string:
		var inner any
		if (strings.HasPrefix(x, "{") || strings.HasPrefix(x, "[")) && json.Unmarshal([]byte(x), &inner) == nil {
			text, _ := json.Marshal(shape(key, inner))
			return string(text)
		}
		if shapeKeep[key] {
			return x
		}
		return "<string>"
	case float64:
		if shapeKeep[key] {
			return x
		}
		return "<number>"
	case bool:
		if shapeKeep[key] {
			return x
		}
		return "<bool>"
	}
	return v
}
