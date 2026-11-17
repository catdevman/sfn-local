package api

import (
	"context"
	"encoding/json"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// sfnRun is what a comparison reads from one execution.
type sfnRun struct {
	Status, Error, Cause, Output string
}

// compareWithEmulatorSFN runs each optimized integration on this server and
// on the AWS Emulator's own Step Functions, against the same emulated
// services, and checks that the results agree once request IDs, message IDs,
// and other per-call values are masked. The emulator is not AWS, so this
// shows agreement with its model of Step Functions, not with AWS.
func compareWithEmulatorSFN(t *testing.T, s *Service, cfg aws.Config) {
	ctx := context.Background()
	db := dynamodb.NewFromConfig(cfg)
	if _, err := db.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: aws.String("sfn-compare"), BillingMode: ddbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}}}); err != nil {
		t.Fatal(err)
	}
	if err := dynamodb.NewTableExistsWaiter(db).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("sfn-compare")}, time.Minute); err != nil {
		t.Fatal(err)
	}
	queue, err := sqs.NewFromConfig(cfg).CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("sfn-compare")})
	if err != nil {
		t.Fatal(err)
	}
	topic, err := sns.NewFromConfig(cfg).CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("sfn-compare")})
	if err != nil {
		t.Fatal(err)
	}
	theirs := emulatorSFN(t, cfg)

	athenaOut := `"ResultConfiguration":{"OutputLocation":"s3://sfn-local-athena/out/"}`
	cases := []struct{ name, resource, params string }{
		{"ddb-put", "dynamodb:putItem", `{"TableName":"sfn-compare","Item":{"pk":{"S":"a"},"v":{"N":"1"}}}`},
		{"ddb-get", "dynamodb:getItem", `{"TableName":"sfn-compare","Key":{"pk":{"S":"a"}}}`},
		{"ddb-update", "dynamodb:updateItem", `{"TableName":"sfn-compare","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"N":"2"}},"ReturnValues":"ALL_NEW"}`},
		{"ddb-delete", "dynamodb:deleteItem", `{"TableName":"sfn-compare","Key":{"pk":{"S":"none"}}}`},
		{"ddb-missing-table", "dynamodb:getItem", `{"TableName":"sfn-compare-missing","Key":{"pk":{"S":"a"}}}`},
		{"sqs-send", "sqs:sendMessage", `{"QueueUrl":"` + *queue.QueueUrl + `","MessageBody":{"x":1}}`},
		{"sqs-missing-queue", "sqs:sendMessage", `{"QueueUrl":"` + strings.TrimSuffix(*queue.QueueUrl, "sfn-compare") + `sfn-compare-missing","MessageBody":"x"}`},
		{"sns-publish", "sns:publish", `{"TopicArn":"` + *topic.TopicArn + `","Message":"hello"}`},
		{"sns-missing-topic", "sns:publish", `{"TopicArn":"` + *topic.TopicArn + `-missing","Message":"x"}`},
		{"events-put", "events:putEvents", `{"Entries":[{"Source":"sfn-compare","DetailType":"t","Detail":{"x":1}}]}`},
		{"athena-start", "athena:startQueryExecution", `{"QueryString":"SELECT 1","WorkGroup":"primary",` + athenaOut + `}`},
		{"athena-missing-workgroup", "athena:startQueryExecution", `{"QueryString":"SELECT 1","WorkGroup":"sfn-compare-missing"}`},
	}
	for _, c := range cases {
		def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::` + c.resource + `","Parameters":` + c.params + `,"End":true}}}`
		ex := runSlow(t, s, "cmp-"+c.name, def)
		ours := sfnRun{Status: string(ex.Status), Error: ex.Error, Cause: ex.Cause, Output: ex.Output}
		want := theirs(c.name, def)
		if c.name == "events-put" {
			// The emulator's Step Functions adds SDK metadata to putEvents.
			// The sdk-metadata recording shows AWS does not.
			want.Output = withoutMetadata(t, want.Output)
		}
		if got, exp := maskRun(t, ours), maskRun(t, want); !reflect.DeepEqual(got, exp) {
			t.Errorf("%s differs from the emulator's Step Functions:\n ours:   %+v\n theirs: %+v", c.name, got, exp)
		}
	}
}

// emulatorSFN returns a function that runs a definition on the emulator's
// Step Functions, under a role it may assume, and waits for the result.
func emulatorSFN(t *testing.T, cfg aws.Config) func(name, def string) sfnRun {
	t.Helper()
	ctx := context.Background()
	role, err := iam.NewFromConfig(cfg).CreateRole(ctx, &iam.CreateRoleInput{RoleName: aws.String("sfn-compare"),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"states.amazonaws.com"},"Action":"sts:AssumeRole"}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := iam.NewFromConfig(cfg).PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: aws.String("sfn-compare"), PolicyName: aws.String("all"),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`)}); err != nil {
		t.Fatal(err)
	}
	c := sfn.NewFromConfig(cfg)
	return func(name, def string) sfnRun {
		t.Helper()
		sm, err := c.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{Name: aws.String("cmp-" + name), Definition: aws.String(def), RoleArn: role.Role.Arn})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		ex, err := c.StartExecution(ctx, &sfn.StartExecutionInput{StateMachineArn: sm.StateMachineArn, Input: aws.String("{}")})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
			d, err := c.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: ex.ExecutionArn})
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if d.Status != sfntypes.ExecutionStatusRunning {
				return sfnRun{Status: string(d.Status), Error: aws.ToString(d.Error), Cause: aws.ToString(d.Cause), Output: aws.ToString(d.Output)}
			}
		}
		t.Fatalf("%s: the emulator's execution did not finish", name)
		return sfnRun{}
	}
}

// volatile names values that differ on every call. Header names are
// compared in lower case, since Go's HTTP client rewrites their case.
var volatile = map[string]bool{
	"x-amzn-requestid": true, "x-amz-crc32": true, "content-length": true,
	"RequestId": true, "MessageId": true, "EventId": true, "QueryExecutionId": true,
}

var requestIDPart = regexp.MustCompile(`Request ID: [^;)]+`)

// maskRun returns a run with volatile values replaced and header names in
// lower case, so two runs of the same call compare equal.
func maskRun(t *testing.T, r sfnRun) any {
	t.Helper()
	out := map[string]any{"Status": r.Status, "Error": r.Error, "Cause": requestIDPart.ReplaceAllString(r.Cause, "Request ID: <id>")}
	if r.Output != "" {
		var v any
		if err := json.Unmarshal([]byte(r.Output), &v); err != nil {
			t.Fatalf("output %q: %v", r.Output, err)
		}
		out["Output"] = maskValue(v, false)
	}
	return out
}

func maskValue(v any, headers bool) any {
	switch v := v.(type) {
	case map[string]any:
		m := map[string]any{}
		for k, x := range v {
			if headers {
				k = strings.ToLower(k)
			}
			// The emulator's Step Functions calls its services without a
			// Date header. AWS's answers carry one, as the lambda-invoke
			// recording shows, so this server keeps it.
			if headers && k == "date" {
				continue
			}
			if volatile[k] {
				m[k] = "<x>"
				continue
			}
			m[k] = maskValue(x, k == "AllHttpHeaders" || k == "HttpHeaders")
		}
		return m
	case []any:
		l := make([]any, len(v))
		for i, x := range v {
			l[i] = maskValue(x, false)
		}
		return l
	}
	return v
}

// withoutMetadata drops SdkHttpMetadata and SdkResponseMetadata from a result.
func withoutMetadata(t *testing.T, out string) string {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out), &obj); err != nil {
		t.Fatalf("output %q: %v", out, err)
	}
	delete(obj, "SdkHttpMetadata")
	delete(obj, "SdkResponseMetadata")
	text, _ := json.Marshal(obj)
	return string(text)
}
