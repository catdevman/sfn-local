package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/apigateway"
	apitypes "github.com/aws/aws-sdk-go-v2/service/apigateway/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/catdevman/sfn-local/internal/awscheck"
)

// integrationPolicy lets the optimized-integration scenarios call ECS, the
// rule Step Functions keeps for ECS .sync, DynamoDB, SQS, SNS, and
// EventBridge. Resources are * so a missing table, queue, or topic is
// reported as missing rather than as AccessDenied.
const integrationPolicy = `{"Version":"2012-10-17","Statement":[
	{"Effect":"Allow","Action":["ecs:RunTask","ecs:DescribeTasks","ecs:StopTask"],"Resource":"*"},
	{"Effect":"Allow","Action":["events:PutTargets","events:PutRule","events:DescribeRule","events:PutEvents"],"Resource":"*"},
	{"Effect":"Allow","Action":["dynamodb:PutItem","dynamodb:GetItem","sqs:SendMessage","sns:Publish"],"Resource":"*"}]}`

// metadataResources creates the table, queue, and topic sdk-metadata calls.
// drop deletes them, and is set as soon as there is something to delete.
func metadataResources(ctx context.Context, cfg aws.Config, prefix string, in *awscheck.IntegrationEnv) (func(), error) {
	db, q, topics := dynamodb.NewFromConfig(cfg), sqs.NewFromConfig(cfg), sns.NewFromConfig(cfg)
	var steps []func()
	drop := func() {
		for i := len(steps) - 1; i >= 0; i-- {
			steps[i]()
		}
	}
	in.Table = prefix + "table"
	if _, err := db.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: &in.Table, BillingMode: ddbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}}}); err != nil {
		return drop, fmt.Errorf("create table: %w", err)
	}
	steps = append(steps, func() {
		if _, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &in.Table}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete table:", err)
		}
	})
	if err := dynamodb.NewTableExistsWaiter(db).Wait(ctx, &dynamodb.DescribeTableInput{TableName: &in.Table}, 2*time.Minute); err != nil {
		return drop, fmt.Errorf("wait for table: %w", err)
	}
	queue, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(prefix + "queue")})
	if err != nil {
		return drop, fmt.Errorf("create queue: %w", err)
	}
	in.QueueURL = *queue.QueueUrl
	steps = append(steps, func() {
		if _, err := q.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: &in.QueueURL}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete queue:", err)
		}
	})
	topic, err := topics.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String(prefix + "topic")})
	if err != nil {
		return drop, fmt.Errorf("create topic: %w", err)
	}
	in.TopicARN = *topic.TopicArn
	steps = append(steps, func() {
		if _, err := topics.DeleteTopic(ctx, &sns.DeleteTopicInput{TopicArn: &in.TopicARN}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete topic:", err)
		}
	})
	return drop, nil
}

// ecsImage is a public image, so the task needs no execution role.
const ecsImage = "public.ecr.aws/docker/library/busybox:stable"

// ecsResources creates a cluster and a Fargate task definition whose
// container, app, runs true, and finds the default VPC's subnets and
// security group. scrub gets the network IDs.
func ecsResources(ctx context.Context, cfg aws.Config, prefix string, in *awscheck.IntegrationEnv, scrub map[string]string) (func(), error) {
	ec, ec2c := ecs.NewFromConfig(cfg), ec2.NewFromConfig(cfg)
	var steps []func()
	drop := func() {
		for i := len(steps) - 1; i >= 0; i-- {
			steps[i]()
		}
	}
	vpcs, err := ec2c.DescribeVpcs(ctx, &ec2.DescribeVpcsInput{Filters: []ec2types.Filter{{Name: aws.String("is-default"), Values: []string{"true"}}}})
	if err != nil {
		return drop, fmt.Errorf("describe vpcs: %w", err)
	}
	if len(vpcs.Vpcs) == 0 {
		return drop, errors.New("ecs-sync needs a default VPC in this region")
	}
	vpc := *vpcs.Vpcs[0].VpcId
	scrub[vpc] = "<vpc>"
	subnets, err := ec2c.DescribeSubnets(ctx, &ec2.DescribeSubnetsInput{Filters: []ec2types.Filter{
		{Name: aws.String("vpc-id"), Values: []string{vpc}}, {Name: aws.String("default-for-az"), Values: []string{"true"}}}})
	if err != nil {
		return drop, fmt.Errorf("describe subnets: %w", err)
	}
	for _, s := range subnets.Subnets {
		in.ECSSubnets = append(in.ECSSubnets, *s.SubnetId)
		scrub[*s.SubnetId] = "<subnet>"
	}
	if len(in.ECSSubnets) == 0 {
		return drop, errors.New("the default VPC has no default subnets")
	}
	groups, err := ec2c.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{Filters: []ec2types.Filter{
		{Name: aws.String("vpc-id"), Values: []string{vpc}}, {Name: aws.String("group-name"), Values: []string{"default"}}}})
	if err != nil {
		return drop, fmt.Errorf("describe security groups: %w", err)
	}
	if len(groups.SecurityGroups) == 0 {
		return drop, errors.New("the default VPC has no default security group")
	}
	in.ECSSecurityGroup = *groups.SecurityGroups[0].GroupId
	scrub[in.ECSSecurityGroup] = "<sg>"

	// A first use of ECS in an account creates its service-linked role,
	// which RunTask then cannot assume for a while.
	if _, err := iam.NewFromConfig(cfg).CreateServiceLinkedRole(ctx, &iam.CreateServiceLinkedRoleInput{AWSServiceName: aws.String("ecs.amazonaws.com")}); err == nil {
		fmt.Println("created the ECS service-linked role; waiting a minute for it to work ...")
		time.Sleep(time.Minute)
	} else if !strings.Contains(err.Error(), "has been taken") {
		return drop, fmt.Errorf("create the ECS service-linked role: %w", err)
	}

	in.ECSCluster = prefix + "cluster"
	if _, err := ec.CreateCluster(ctx, &ecs.CreateClusterInput{ClusterName: &in.ECSCluster}); err != nil {
		return drop, fmt.Errorf("create cluster: %w", err)
	}
	steps = append(steps, func() {
		// A cluster with running tasks cannot be deleted.
		list, err := ec.ListTasks(ctx, &ecs.ListTasksInput{Cluster: &in.ECSCluster})
		if err == nil && len(list.TaskArns) > 0 {
			for _, arn := range list.TaskArns {
				_, _ = ec.StopTask(ctx, &ecs.StopTaskInput{Cluster: &in.ECSCluster, Task: aws.String(arn), Reason: aws.String("awsrecord cleanup")})
			}
			_ = ecs.NewTasksStoppedWaiter(ec).Wait(ctx, &ecs.DescribeTasksInput{Cluster: &in.ECSCluster, Tasks: list.TaskArns}, 5*time.Minute)
		}
		if _, err := ec.DeleteCluster(ctx, &ecs.DeleteClusterInput{Cluster: &in.ECSCluster}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete cluster:", err)
		}
	})
	in.ECSTaskDefinition = prefix + "task"
	def, err := ec.RegisterTaskDefinition(ctx, &ecs.RegisterTaskDefinitionInput{Family: &in.ECSTaskDefinition,
		NetworkMode: ecstypes.NetworkModeAwsvpc, RequiresCompatibilities: []ecstypes.Compatibility{ecstypes.CompatibilityFargate},
		Cpu: aws.String("256"), Memory: aws.String("512"),
		ContainerDefinitions: []ecstypes.ContainerDefinition{{Name: aws.String("app"), Image: aws.String(ecsImage), Essential: aws.Bool(true), Command: []string{"true"}}}})
	if err != nil {
		return drop, fmt.Errorf("register task definition: %w", err)
	}
	arn := def.TaskDefinition.TaskDefinitionArn
	steps = append(steps, func() {
		if _, err := ec.DeregisterTaskDefinition(ctx, &ecs.DeregisterTaskDefinitionInput{TaskDefinition: arn}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: deregister task definition:", err)
			return
		}
		if _, err := ec.DeleteTaskDefinitions(ctx, &ecs.DeleteTaskDefinitionsInput{TaskDefinitions: []string{*arn}}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete task definition:", err)
		}
	})
	return drop, nil
}

// echoTemplate passes what the echo resource received to the echo function,
// which answers {"echo": <this>}.
const echoTemplate = `{"method":"$context.httpMethod","path":"$context.resourcePath",` +
	`"query":"$util.escapeJavaScript($input.params().querystring.get('q'))",` +
	`"header":"$util.escapeJavaScript($input.params().header.get('X-Test'))",` +
	`"contentType":"$util.escapeJavaScript($input.params().header.get('Content-Type'))",` +
	`"body":"$util.escapeJavaScript($input.body)"}`

// apiResources deploys the REST API apigateway-invoke calls, at stage test:
// echo, a Lambda integration over function; text, a mock answering text/plain
// hello; and fail, a mock answering 400. scrub gets the API id.
func apiResources(ctx context.Context, cfg aws.Config, prefix, account, function string, in *awscheck.IntegrationEnv, scrub map[string]string) (func(), error) {
	gw := apigateway.NewFromConfig(cfg)
	drop := func() {}
	api, err := gw.CreateRestApi(ctx, &apigateway.CreateRestApiInput{Name: aws.String(prefix + "api"),
		EndpointConfiguration: &apitypes.EndpointConfiguration{Types: []apitypes.EndpointType{apitypes.EndpointTypeRegional}}})
	if err != nil {
		return drop, fmt.Errorf("create rest api: %w", err)
	}
	id := api.Id
	drop = func() {
		if _, err := gw.DeleteRestApi(ctx, &apigateway.DeleteRestApiInput{RestApiId: id}); err != nil {
			fmt.Fprintln(os.Stderr, "cleanup: delete rest api:", err)
		}
	}
	scrub[*id] = "<api>"
	resources, err := gw.GetResources(ctx, &apigateway.GetResourcesInput{RestApiId: id})
	if err != nil {
		return drop, fmt.Errorf("get resources: %w", err)
	}
	var root *string
	for _, r := range resources.Items {
		if aws.ToString(r.Path) == "/" {
			root = r.Id
		}
	}
	jsonOnly := map[string]string{"application/json": `{"statusCode": 200}`}
	type route struct {
		path, method string
		integration  apigateway.PutIntegrationInput
		status       string
		templates    map[string]string
		headers      map[string]string
	}
	fnARN := "arn:aws:lambda:" + cfg.Region + ":" + account + ":function:" + function
	routes := []route{
		{path: "echo", method: "ANY", status: "200", integration: apigateway.PutIntegrationInput{Type: apitypes.IntegrationTypeAws,
			IntegrationHttpMethod: aws.String("POST"), PassthroughBehavior: aws.String("NEVER"),
			Uri:              aws.String("arn:aws:apigateway:" + cfg.Region + ":lambda:path/2015-03-31/functions/" + fnARN + "/invocations"),
			RequestTemplates: map[string]string{"application/json": echoTemplate, "text/plain": echoTemplate}}},
		{path: "text", method: "GET", status: "200", integration: apigateway.PutIntegrationInput{Type: apitypes.IntegrationTypeMock, RequestTemplates: jsonOnly},
			templates: map[string]string{"application/json": "hello"}, headers: map[string]string{"method.response.header.Content-Type": "'text/plain'"}},
		{path: "fail", method: "GET", status: "400", integration: apigateway.PutIntegrationInput{Type: apitypes.IntegrationTypeMock,
			RequestTemplates: map[string]string{"application/json": `{"statusCode": 400}`}},
			templates: map[string]string{"application/json": `{"error":"bad"}`}},
	}
	for _, r := range routes {
		res, err := gw.CreateResource(ctx, &apigateway.CreateResourceInput{RestApiId: id, ParentId: root, PathPart: aws.String(r.path)})
		if err != nil {
			return drop, fmt.Errorf("create resource %s: %w", r.path, err)
		}
		if _, err := gw.PutMethod(ctx, &apigateway.PutMethodInput{RestApiId: id, ResourceId: res.Id, HttpMethod: &r.method, AuthorizationType: aws.String("NONE")}); err != nil {
			return drop, fmt.Errorf("put method %s: %w", r.path, err)
		}
		integration := r.integration
		integration.RestApiId, integration.ResourceId, integration.HttpMethod = id, res.Id, &r.method
		if _, err := gw.PutIntegration(ctx, &integration); err != nil {
			return drop, fmt.Errorf("put integration %s: %w", r.path, err)
		}
		declared := map[string]bool{}
		for name := range r.headers {
			declared[name] = true
		}
		if _, err := gw.PutMethodResponse(ctx, &apigateway.PutMethodResponseInput{RestApiId: id, ResourceId: res.Id, HttpMethod: &r.method,
			StatusCode: &r.status, ResponseModels: map[string]string{"application/json": "Empty"}, ResponseParameters: declared}); err != nil {
			return drop, fmt.Errorf("put method response %s: %w", r.path, err)
		}
		if _, err := gw.PutIntegrationResponse(ctx, &apigateway.PutIntegrationResponseInput{RestApiId: id, ResourceId: res.Id, HttpMethod: &r.method,
			StatusCode: &r.status, ResponseTemplates: r.templates, ResponseParameters: r.headers}); err != nil {
			return drop, fmt.Errorf("put integration response %s: %w", r.path, err)
		}
	}
	if _, err := lambda.NewFromConfig(cfg).AddPermission(ctx, &lambda.AddPermissionInput{FunctionName: &function, StatementId: aws.String("apigateway"),
		Action: aws.String("lambda:InvokeFunction"), Principal: aws.String("apigateway.amazonaws.com"),
		SourceArn: aws.String("arn:aws:execute-api:" + cfg.Region + ":" + account + ":" + *id + "/*")}); err != nil {
		return drop, fmt.Errorf("add lambda permission: %w", err)
	}
	in.APIStage = "test"
	if _, err := gw.CreateDeployment(ctx, &apigateway.CreateDeploymentInput{RestApiId: id, StageName: &in.APIStage}); err != nil {
		return drop, fmt.Errorf("create deployment: %w", err)
	}
	in.APIEndpoint = *id + ".execute-api." + cfg.Region + ".amazonaws.com"
	// A new API's DNS name and stage take a little while to answer.
	url := "https://" + in.APIEndpoint + "/test/text"
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(5 * time.Second) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return drop, nil
			}
		}
		if time.Now().After(deadline) {
			return drop, fmt.Errorf("%s does not answer 200 after 2 minutes", url)
		}
	}
}
