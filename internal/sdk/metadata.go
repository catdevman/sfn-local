package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// httpReply is the HTTP status and headers of the last response a call read.
type httpReply struct {
	status int
	header http.Header
}

type replyKey struct{}

// withReply returns a context whose calls record their response in the
// returned httpReply.
func withReply(ctx context.Context) (context.Context, *httpReply) {
	r := &httpReply{}
	return context.WithValue(ctx, replyKey{}, r), r
}

// recordReply copies each response into the httpReply on the call's context,
// if there is one. It runs inside the stack, so the SDK's own handling of the
// context does not hide it.
func recordReply(stack *middleware.Stack) error {
	return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("RecordReply",
		func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
			out, md, err := next.HandleDeserialize(ctx, in)
			if r, ok := ctx.Value(replyKey{}).(*httpReply); ok {
				if resp, ok := out.RawResponse.(*smithyhttp.Response); ok && resp != nil {
					r.status = resp.StatusCode
					r.header = resp.Header.Clone()
				}
			}
			return out, md, err
		}), middleware.Before)
}

// withSdkMetadata adds SdkHttpMetadata and SdkResponseMetadata to a result
// object, as Step Functions writes them from the AWS SDK for Java response.
// SdkResponseMetadata names the request ID only when the service sent one.
func withSdkMetadata(out string, reply *httpReply) (string, error) {
	if reply == nil || reply.status == 0 {
		return out, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out), &obj); err != nil {
		return "", err
	}
	if obj == nil {
		obj = map[string]json.RawMessage{}
	}
	all := map[string][]string{}
	single := map[string]string{}
	for name, values := range reply.header {
		all[name] = values
		if len(values) > 0 {
			single[name] = values[0]
		}
	}
	response := map[string]string{}
	if id := reply.header.Get("X-Amzn-Requestid"); id != "" {
		response["RequestId"] = id
	}
	add := func(name string, v any) error {
		raw, err := json.Marshal(v)
		obj[name] = raw
		return err
	}
	if err := add("SdkHttpMetadata", map[string]any{"AllHttpHeaders": all, "HttpHeaders": single, "HttpStatusCode": reply.status}); err != nil {
		return "", err
	}
	if err := add("SdkResponseMetadata", response); err != nil {
		return "", err
	}
	text, err := json.Marshal(obj)
	return string(text), err
}

// javaV1Error rewrites a ServiceError cause in the AWS SDK for Java v1 shape
// that some optimized integrations report, such as
// "<message> (Service: AmazonAthena; Status Code: 400; Error Code:
// InvalidRequestException; Proxy: null)". The request ID is included when
// the service sent one. Other errors pass through.
func javaV1Error(service string, err error) error {
	var se *ServiceError
	if !errors.As(err, &se) || se.detail == nil {
		return err
	}
	d := se.detail
	cause := fmt.Sprintf("%s (Service: %s; Status Code: %d; Error Code: %s", d.message, service, d.status, d.code)
	if d.requestID != "" {
		cause += "; Request ID: " + d.requestID
	}
	return &ServiceError{Name: se.Name, Cause: cause + "; Proxy: null)", detail: d}
}
