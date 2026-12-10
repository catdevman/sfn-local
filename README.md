# sfn-local

[![License](https://img.shields.io/badge/license-Apache_2.0-blue)](LICENSE)
[![GitHub Release](https://img.shields.io/github/v/release/catdevman/sfn-local)](https://github.com/catdevman/sfn-local/releases)
[![Go Version](https://img.shields.io/github/go-mod/go-version/catdevman/sfn-local)](go.mod)

sfn-local is a local AWS Step Functions server written in Go, shipped as the `sfnlocal` binary. It speaks the same AWS JSON 1.0 interface as Step Functions Local 2.0.0, so clients that point `--endpoint-url` at port 8083 keep working. It also runs what that archived image rejects: `QueryLanguage: JSONata`, workflow variables, Distributed Map, redrive, versions, and aliases. It is a single binary. Everything is kept in memory and is gone when the process exits.

## Features

- Drop-in for Step Functions Local 2.0.0: the same port, operation names, error `__type` strings, ARN shapes, mock file, and `WAIT_TIME_SCALE`
- JSONPath and JSONata, including `Assign`, `$states`, and variable scope
- Every state type: Pass, Task, Choice, Wait, Succeed, Fail, Parallel, and Map
- The eighteen intrinsic functions, plus the Step Functions JSONata functions
- Retry and Catch, with the runtime error causes AWS reports
- Distributed Map: each item or batch runs as a child execution, with the Map Run API, `ItemReader` from S3, `ResultWriter` export to S3, and Map Run redrive
- `RedriveExecution`, `TestState`, `ValidateStateMachineDefinition`, state machine versions, and aliases
- Activities and `.waitForTaskToken` callbacks
- Optimized integrations for Lambda, SQS, SNS, DynamoDB, EventBridge, ECS (`runTask.sync`), API Gateway, Athena (`startQueryExecution.sync`), and nested Step Functions (`.sync`, `.sync:2`)
- HTTP Tasks (`arn:aws:states:::http:invoke`) that call any HTTP API, with API key, basic, and OAuth client-credentials connections
- `aws-sdk:` tasks through the AWS SDK for Go v2, for S3, DynamoDB, SQS, SNS, EventBridge, ECS, Athena, Lambda, Secrets Manager, SSM, and Step Functions
- `MockConfigFile.json` test cases that work the same way as in Step Functions Local and LocalStack
- A web dashboard of state machines, executions, and history
- Behavior is checked against recordings from real AWS and against the AWS Emulator

## Table of Contents

- [Version and Compatibility](#version-and-compatibility)
- [Installation](#installation)
- [Basic Usage](#basic-usage)
  - [Starting the server](#starting-the-server)
  - [Running a state machine](#running-a-state-machine)
  - [The dashboard](#the-dashboard)
  - [Mocked test cases](#mocked-test-cases)
  - [Calling other services](#calling-other-services)
  - [HTTP Tasks](#http-tasks)
  - [Using the AWS Emulator](#using-the-aws-emulator)
- [Configuration](#configuration)
- [Error profiles](#error-profiles)
- [Security](#security)
- [Examples](#examples)
- [Conformance](#conformance)
- [Specifications](#specifications)
- [Contributing](#contributing)
- [License](#license)

## Version and Compatibility

- Releases for Linux, macOS, and Windows, on amd64 and arm64
- Building from source needs Go 1.25 or newer
- The wire interface matches Step Functions Local 2.0.0. The `--compat=sfn-local` profile also matches its error shapes

## Installation

### Homebrew

```bash
brew install catdevman/tools/sfnlocal
```

### Release archives

Each `v*` tag publishes `sfnlocal_<version>_<os>_<arch>.tar.gz`, or `.zip` on Windows, to [GitHub Releases](https://github.com/catdevman/sfn-local/releases). `sfnlocal_<version>_checksums.txt` lists the SHA-256 sums.

### From source

```bash
go install github.com/catdevman/sfn-local/cmd/sfnlocal@latest
```

## Basic Usage

### Starting the server

```bash
sfnlocal --bind-address 127.0.0.1
```

The server listens on port `8083`. It prints the address and the dashboard URL when it starts. `sfnlocal --help` lists every flag.

### Running a state machine

SigV4 is not checked, but the AWS CLI still wants credentials before it sends a request. Dummy values work:

```bash
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_DEFAULT_REGION=us-east-1

aws stepfunctions create-state-machine \
  --endpoint-url http://127.0.0.1:8083 \
  --name hello \
  --role-arn arn:aws:iam::123456789012:role/local \
  --definition '{
    "QueryLanguage": "JSONata",
    "StartAt": "Greet",
    "States": {
      "Greet": {
        "Type": "Pass",
        "Output": "{% \"Hello, \" & $states.input.name %}",
        "End": true
      }
    }
  }'

aws stepfunctions start-execution \
  --endpoint-url http://127.0.0.1:8083 \
  --state-machine-arn arn:aws:states:us-east-1:123456789012:stateMachine:hello \
  --input '{"name": "world"}'
```

The default account is `123456789012` and the default region is `us-east-1`. Use `describe-execution` and `get-execution-history` the same way as on AWS. Any AWS SDK works when its endpoint is set to the server.

### The dashboard

Open http://127.0.0.1:8083/dashboard to see state machines, executions, and each execution's history. API calls stay POST.

### Mocked test cases

Tasks can return canned results instead of calling a service. Put the cases in `MockConfigFile.json` in the working directory, or point `SFN_MOCK_CONFIG` at another file:

```json
{
  "StateMachines": {
    "checkout": {
      "TestCases": {
        "HappyPath": { "ChargeCard": "ChargeOk" }
      }
    }
  },
  "MockedResponses": {
    "ChargeOk": {
      "0": { "Throw": { "Error": "CustomError", "Cause": "first try" } },
      "1-3": { "Return": { "ok": true } }
    }
  }
}
```

To pick a test case, add `#<TestCase>` to the end of the state machine ARN when you start an execution:

```bash
aws stepfunctions start-execution \
  --endpoint-url http://127.0.0.1:8083 \
  --state-machine-arn 'arn:aws:states:us-east-1:123456789012:stateMachine:checkout#HappyPath'
```

The keys under a response are attempt numbers or ranges. The server re-reads the file when it changes.

### Calling other services

A Task that is not mocked calls a real endpoint. It only does this when that endpoint is configured; otherwise the execution fails with a clear error.

- **Optimized integrations** such as `arn:aws:states:::sqs:sendMessage` use the endpoint flag for their service, such as `--sqs-endpoint`. DynamoDB, SQS, SNS, EventBridge, and ECS also use `AWS_ENDPOINT_URL` when their own endpoint is not set.
- **`aws-sdk:` tasks** such as `arn:aws:states:::aws-sdk:s3:getObject` use `AWS_ENDPOINT_URL`, or `AWS_ENDPOINT_URL_<SERVICE>` for one service. [internal/invoke/operations.toml](internal/invoke/operations.toml) lists the operations that run.
- **Lambda** uses `--lambda-endpoint`.

For example, with DynamoDB Local on port 8000:

```bash
sfnlocal --bind-address 127.0.0.1 --dynamodb-endpoint http://127.0.0.1:8000
```

Outbound calls read the standard AWS SDK variables, such as `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, `AWS_CONFIG_FILE`, and `AWS_CA_BUNDLE`.

### HTTP Tasks

An HTTP Task calls its `ApiEndpoint` directly, adding the credentials of the EventBridge connection named in `Authentication.ConnectionArn`. List your connections in `ConnectionsFile.json` in the working directory, or point `SFN_CONNECTIONS_CONFIG` at another file. Each one is keyed by its ARN or its name, in the same shape as EventBridge `CreateConnection` and CloudFormation's `AWS::Events::Connection`:

```json
{
  "Connections": {
    "payments": {
      "AuthorizationType": "API_KEY",
      "AuthParameters": {
        "ApiKeyAuthParameters": { "ApiKeyName": "Authorization", "ApiKeyValue": "Bearer sk_test_local" },
        "InvocationHttpParameters": {
          "HeaderParameters": [{ "Key": "X-Env", "Value": "local" }]
        }
      }
    }
  }
}
```

```json
"Charge": {
  "Type": "Task",
  "Resource": "arn:aws:states:::http:invoke",
  "Parameters": {
    "ApiEndpoint": "http://127.0.0.1:9000/charges",
    "Method": "POST",
    "Authentication": { "ConnectionArn": "arn:aws:events:us-east-1:123456789012:connection/payments/0f1e2d3c-0000-0000-0000-000000000000" },
    "RequestBody": { "amount": 1200 }
  },
  "End": true
}
```

`BASIC` and `OAUTH_CLIENT_CREDENTIALS` connections work too. For OAuth, the server requests the token from `AuthorizationEndpoint` and reuses it until shortly before it expires. If a connection isn't in the file and the EventBridge and Secrets Manager endpoints are set, as with LocalStack, the server reads the connection and its secret from there instead. Unlike AWS, `http://` endpoints work, so you can call servers on your machine.

> [!WARNING]
> An HTTP Task can call any host the server can reach, and sends the connection's credentials there. It only runs through a connection you configured, but anyone who can reach the port can use those connections.

### Using the AWS Emulator

The Getting Started exports from the [AWS Emulator](https://github.com/aws/aws-emulator) work as written. Also set `API_GATEWAY_ENDPOINT` to the same URL as `AWS_ENDPOINT_URL`.

## Configuration

A flag overrides its environment variable. Each flag has a camelCase short form, such as `-dynamoDBEndpoint`, so the command lines written for Step Functions Local keep working.

| Flag | Environment | Default | Description |
| --- | --- | --- | --- |
| `--port` | `PORT` | `8083` | Listen port |
| `--bind-address` | `BIND_ADDRESS` | `0.0.0.0` | Listen address. Use `127.0.0.1` unless the port is meant to be reachable |
| `--aws-account` | `AWS_ACCOUNT_ID` | `123456789012` | Account id used in ARNs |
| `--aws-region` | `AWS_DEFAULT_REGION` | `us-east-1` | Region used in ARNs |
| `--compat` | `SFN_COMPAT` | `smithy` | Error profile: `smithy` or `sfn-local` |
| `--wait-time-scale` | `WAIT_TIME_SCALE` | unset | Multiplies Wait state durations. `0` skips them, `0.5` halves them |
| | `SFN_MOCK_CONFIG` | `./MockConfigFile.json` | Mock file |
| `--connections-config` | `SFN_CONNECTIONS_CONFIG` | `./ConnectionsFile.json` | Connections for HTTP Tasks |
| `--aws-endpoint-url` | `AWS_ENDPOINT_URL` | empty | Endpoint for `aws-sdk:` tasks. The DynamoDB, SQS, SNS, EventBridge, and ECS integrations use it when their own endpoint is not set. `AWS_ENDPOINT_URL_<SERVICE>` overrides it for one service |
| `--lambda-endpoint` | `LAMBDA_ENDPOINT` | empty | Lambda |
| `--dynamodb-endpoint` | `DYNAMODB_ENDPOINT` | empty | DynamoDB |
| `--sqs-endpoint` | `SQS_ENDPOINT` | empty | SQS |
| `--sns-endpoint` | `SNS_ENDPOINT` | empty | SNS |
| `--eventbridge-endpoint` | `EVENTBRIDGE_ENDPOINT` | empty | EventBridge |
| `--ecs-endpoint` | `ECS_ENDPOINT` | empty | ECS |
| `--api-gateway-endpoint` | `API_GATEWAY_ENDPOINT` | empty | API Gateway |
| `--step-functions-athena` | `STEP_FUNCTIONS_ATHENA` | empty | Athena |
| `--step-functions-endpoint` | `STEP_FUNCTIONS_ENDPOINT` | empty | Nested Step Functions executions |

The Batch, Glue, SageMaker, EKS, DataBrew, and EMR on EKS flags are accepted for compatibility, but those integrations do not run.

> [!NOTE]
> Step Functions Local 2.0.0 ignores `-apiGatewayEndpoint`, `--api-gateway-endpoint`, `API_GATEWAY_ENDPOINT`, and the EventBridge equivalents, because they are left out of the list of options it parses. This server honors them.

## Error profiles

By default, errors use the public Smithy shape id: `__type` and `X-Amzn-Errortype` are `com.amazonaws.sfn#<ShapeName>`. `--compat=sfn-local` returns the error shapes Step Functions Local returns. In that profile, the operations the jar never had (versions, aliases, validation, and redrive) return `UnsupportedOperation`.

## Security

> [!CAUTION]
> The server checks no credentials and stores definitions, inputs, outputs, and task tokens in memory. Bind `127.0.0.1` unless you publish the port on purpose, and do not expose it beyond the host or the compose network.

## Examples

[examples/](examples/) has state machine definitions, each with an input and the output it produces: Pass and Choice flows of three sizes, Parallel, Map, JSONata, Catch, a combined workflow, and DynamoDB and Lambda tasks. `go test ./examples` runs the ones that need no outside service.

## Conformance

Behavior that Step Functions Local cannot show, such as Distributed Map, redrive, `aws-sdk:` errors, runtime error causes, and callbacks, is compared with real AWS:

```bash
go run ./cmd/awsrecord                          # record scenarios in your AWS account
go test ./internal/api -run TestAWSRecordings   # list every difference from this server
```

`awsrecord` runs the `internal/awscheck` scenarios in the account and region the AWS CLI uses, writes the results to `internal/awscheck/testdata`, and deletes what it created. With `aws-emulator` installed, `go test ./internal/api -run TestAWSEmulator` runs ECS, API Gateway, Athena, and `aws-sdk:sfn` against it. See "AWS recordings" and "AWS Emulator" in [docs/spec.md](docs/spec.md).

## Specifications

Three specifications sit side by side. They are different documents.

| Spec | Path | Who controls it | How it updates |
| --- | --- | --- | --- |
| Local runner | [docs/spec.md](docs/spec.md) | This project | Edited here. The AWS sync does not touch it. |
| Step Functions API | [aws-spec/states-api/](aws-spec/states-api/) | AWS, via [api-models-aws](https://github.com/aws/api-models-aws/blob/main/models/sfn/service/2016-11-23/sfn-2016-11-23.json) | `.github/workflows/sync-aws-spec.yml` replaces the Smithy snapshot and regenerates `operations.json`. |
| Amazon States Language | [aws-spec/asl/spec.html](aws-spec/asl/spec.html) | AWS, via [states-language.net/spec.html](https://states-language.net/spec.html) | The same workflow replaces `spec.html` when the published page changes. The copy is kept verbatim. |

`aws-spec/` also holds:

- `jsonata/`: the JSONata 2.0.6 language reference, the version Step Functions names. The runtime is `github.com/recolabs/gnata` v0.6.2. The sync job does not move this pin, but it does hash the AWS page that states the version.
- `page-watch.json`: SHA-256 hashes of the developer guide pages for quotas, intrinsics, TestState, redrive, activities, and other behavior. Those pages are not copied.
- `release-notes.json`, `document-history.json`, `recent-launches.json`, and `sdk-integrations.json`: changelog feeds the same workflow refreshes.

The workflow runs daily. It regenerates the Go code and opens a pull request when a snapshot changes. Its bot may commit only `aws-spec/**`, `internal/api/gen/**`, and `internal/asl/specgen/**`. The pull request lists new operations, members, ASL fields, and error names. To run the same steps locally:

```bash
python3 aws-spec/tools/sync_aws_spec.py
go generate ./...
```

## Contributing

Issues and pull requests are welcome. [docs/spec.md](docs/spec.md) is the source of truth for how a state runs, so a behavior change updates it in the same pull request. Before you open a pull request, run `go test ./...`. Run `go generate ./...` after changing anything under `aws-spec/`.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
