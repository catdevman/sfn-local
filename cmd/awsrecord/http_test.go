package main

import (
	"encoding/json"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/catdevman/sfn-local/internal/awscheck"
)

// TestConnectionSpecsDecode checks that the shared connection specs fill the
// SDK's CreateConnection types, which have no JSON tags.
func TestConnectionSpecsDecode(t *testing.T) {
	specs := awscheck.Connections("https://example.test/")
	decode := func(kind string) ebtypes.CreateConnectionAuthRequestParameters {
		var auth ebtypes.CreateConnectionAuthRequestParameters
		if err := json.Unmarshal(specs[kind].AuthParameters, &auth); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		return auth
	}
	key := decode("apiKey")
	if aws.ToString(key.ApiKeyAuthParameters.ApiKeyValue) != "local-api-key-value" || len(key.InvocationHttpParameters.BodyParameters) != 1 {
		t.Errorf("apiKey: %+v", key)
	}
	basic := decode("basic")
	if aws.ToString(basic.BasicAuthParameters.Password) != "local-password" {
		t.Errorf("basic: %+v", basic)
	}
	o := decode("oauth").OAuthParameters
	if aws.ToString(o.AuthorizationEndpoint) != "https://example.test/oauth/token" || o.HttpMethod != ebtypes.ConnectionOAuthHttpMethodPost ||
		aws.ToString(o.ClientParameters.ClientSecret) != "local-client-secret" || len(o.OAuthHttpParameters.QueryStringParameters) != 1 {
		t.Errorf("oauth: %+v", o)
	}
}
