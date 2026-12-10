package sdk

import (
	"context"
	"encoding/json"
	"fmt"
)

// integration is an optimized arn:aws:states::: resource that runs through
// an aws-sdk action. Its errors use the Step Functions service name, such as
// DynamoDB.ConditionalCheckFailedException, not the aws-sdk prefix.
type integration struct {
	id, action, prefix string
	// fallback names an error the service did not classify. Empty means
	// <prefix>.ServiceException.
	fallback string
	// asText rewrites members that may be any JSON value into JSON text,
	// such as an SQS MessageBody given as an object.
	asText func(params map[string]any) error
	// javaV1, when set, is the service name in an AWS SDK for Java v1 error
	// cause, such as AmazonAthena. See javaV1Error.
	javaV1 string
	// metadata adds SdkHttpMetadata and SdkResponseMetadata to the
	// integration's own result. Other actions of its service, such as a
	// .sync poll, return the plain reply. Every optimized integration here
	// sets both, as the AWS Emulator's own Step Functions answers.
	metadata bool
}

var integrations = map[string]integration{
	"arn:aws:states:::dynamodb:getItem":           {id: "dynamodb", action: "getItem", prefix: "DynamoDB", javaV1: "AmazonDynamoDBv2", metadata: true},
	"arn:aws:states:::dynamodb:putItem":           {id: "dynamodb", action: "putItem", prefix: "DynamoDB", javaV1: "AmazonDynamoDBv2", metadata: true},
	"arn:aws:states:::dynamodb:updateItem":        {id: "dynamodb", action: "updateItem", prefix: "DynamoDB", javaV1: "AmazonDynamoDBv2", metadata: true},
	"arn:aws:states:::dynamodb:deleteItem":        {id: "dynamodb", action: "deleteItem", prefix: "DynamoDB", javaV1: "AmazonDynamoDBv2", metadata: true},
	"arn:aws:states:::sqs:sendMessage":            {id: "sqs", action: "sendMessage", prefix: "SQS", asText: memberText("MessageBody"), javaV1: "AmazonSQS", metadata: true},
	"arn:aws:states:::sns:publish":                {id: "sns", action: "publish", prefix: "SNS", asText: memberText("Message"), javaV1: "AmazonSNS", metadata: true},
	"arn:aws:states:::events:putEvents":           {id: "eventbridge", action: "putEvents", prefix: "EventBridge", asText: entriesDetail, javaV1: "AmazonCloudWatchEvents"},
	"arn:aws:states:::ecs:runTask":                {id: "ecs", action: "runTask", prefix: "ECS", fallback: "ECS.AmazonECSException", javaV1: "AmazonECS", metadata: true},
	"arn:aws:states:::athena:startQueryExecution": {id: "athena", action: "startQueryExecution", prefix: "Athena", fallback: "Athena.AmazonAthenaException", javaV1: "AmazonAthena", metadata: true},
	"arn:aws:states:::athena:stopQueryExecution":  {id: "athena", action: "stopQueryExecution", prefix: "Athena", fallback: "Athena.AmazonAthenaException", javaV1: "AmazonAthena", metadata: true},
	"arn:aws:states:::athena:getQueryExecution":   {id: "athena", action: "getQueryExecution", prefix: "Athena", fallback: "Athena.AmazonAthenaException", javaV1: "AmazonAthena", metadata: true},
	"arn:aws:states:::athena:getQueryResults":     {id: "athena", action: "getQueryResults", prefix: "Athena", fallback: "Athena.AmazonAthenaException", javaV1: "AmazonAthena", metadata: true},
}

// IsIntegration reports whether resource is an optimized integration this
// package runs. A .sync or .waitForTaskToken suffix is not.
func IsIntegration(resource string) bool {
	_, ok := integrations[resource]
	return ok
}

// SupportsIntegration reports whether the integration's service has an endpoint.
func (c *Caller) SupportsIntegration(resource string) bool {
	in, ok := integrations[resource]
	return ok && c.Supports(in.id, in.action)
}

// IntegrationHint is Hint for an optimized integration resource.
func (c *Caller) IntegrationHint(resource string) string {
	in, ok := integrations[resource]
	if !ok {
		return "this server does not run this integration"
	}
	return c.Hint(in.id, in.action)
}

// CallIntegration runs an optimized integration. Errors are named as Call
// names them, with the integration's prefix. Results encode as recorded from
// AWS: see encoding.
func (c *Caller) CallIntegration(ctx context.Context, resource string, params []byte) (string, error) {
	in, ok := integrations[resource]
	if !ok {
		return "", fmt.Errorf("unsupported resource: %s", resource)
	}
	if in.asText != nil {
		raw, err := parse(params)
		obj, ok := raw.(map[string]any)
		if err != nil || !ok {
			return "", paramErr("service parameters must be a JSON object")
		}
		if err := in.asText(obj); err != nil {
			return "", err
		}
		text, err := json.Marshal(obj)
		if err != nil {
			return "", err
		}
		params = text
	}
	ctx = asIntegration(ctx)
	var reply *httpReply
	if in.metadata {
		ctx, reply = withReply(ctx)
	}
	out, err := c.call(ctx, in.id, in.action, in.prefix, IntegrationFallback(resource), params)
	if err != nil {
		return "", in.errorShape(err)
	}
	if in.metadata {
		return withSdkMetadata(out, reply)
	}
	return out, nil
}

// CallIntegrationAction runs another action of an integration's service and
// names its errors as the integration does, such as describeTasks for a
// .sync ecs:runTask.
func (c *Caller) CallIntegrationAction(ctx context.Context, resource, action string, params []byte) (string, error) {
	in, ok := integrations[resource]
	if !ok {
		return "", fmt.Errorf("unsupported resource: %s", resource)
	}
	ctx = asIntegration(ctx)
	out, err := c.call(ctx, in.id, action, in.prefix, IntegrationFallback(resource), params)
	if err != nil {
		return "", in.errorShape(err)
	}
	return out, nil
}

// errorShape writes a service error's cause as the integration reports it.
func (in integration) errorShape(err error) error {
	if in.javaV1 != "" {
		return javaV1Error(in.javaV1, err)
	}
	return err
}

// IntegrationFallback names a failure the service did not classify, such as
// SQS.ServiceException.
func IntegrationFallback(resource string) string {
	in := integrations[resource]
	if in.fallback != "" {
		return in.fallback
	}
	return in.prefix + ".ServiceException"
}

func memberText(name string) func(map[string]any) error {
	return func(obj map[string]any) error {
		return toText(obj, name)
	}
}

// entriesDetail writes each Entries[].Detail that is not a string as JSON text.
func entriesDetail(obj map[string]any) error {
	entries, _ := obj["Entries"].([]any)
	for _, e := range entries {
		if entry, ok := e.(map[string]any); ok {
			if err := toText(entry, "Detail"); err != nil {
				return err
			}
		}
	}
	return nil
}

func toText(obj map[string]any, name string) error {
	v, ok := obj[name]
	if !ok || v == nil {
		return nil
	}
	if _, isString := v.(string); isString {
		return nil
	}
	text, err := json.Marshal(v)
	if err != nil {
		return err
	}
	obj[name] = string(text)
	return nil
}
