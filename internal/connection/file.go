package connection

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

const maxFileBytes = 1_000_000

// fileCache keeps the parsed connections file, and reads it again when its
// SHA-256 changes, as the mock file is read.
type fileCache struct {
	mu    sync.Mutex
	sum   [32]byte
	conns map[string]Connection
}

// load returns the file's connections by key. A missing file has none.
func (f *fileCache) load(path string) (map[string]Connection, error) {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read connections file %s: %w", path, err)
	}
	if len(raw) > maxFileBytes {
		return nil, fmt.Errorf("connections file %s exceeds %d bytes", path, maxFileBytes)
	}
	sum := sha256.Sum256(raw)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conns != nil && f.sum == sum {
		return f.conns, nil
	}
	conns, err := parseFile(raw)
	if err != nil {
		return nil, fmt.Errorf("connections file %s: %w", path, err)
	}
	f.sum, f.conns = sum, conns
	return conns, nil
}

// fileParams is ConnectionHttpParameters as CreateConnection takes it.
type fileParams struct {
	HeaderParameters      []fileParam
	QueryStringParameters []fileParam
	BodyParameters        []fileParam
}

type fileParam struct{ Key, Value string }

func (p *fileParams) params() HTTPParams {
	if p == nil {
		return HTTPParams{}
	}
	conv := func(in []fileParam) []Param {
		out := make([]Param, len(in))
		for i, s := range in {
			out[i] = Param{s.Key, s.Value}
		}
		return out
	}
	return HTTPParams{Headers: conv(p.HeaderParameters), Query: conv(p.QueryStringParameters), Body: conv(p.BodyParameters)}
}

// parseFile reads {"Connections": {<ARN or name>: <connection>}}, where each
// connection has the AuthorizationType and AuthParameters EventBridge
// CreateConnection and AWS::Events::Connection take.
func parseFile(raw []byte) (map[string]Connection, error) {
	var doc struct {
		Connections map[string]struct {
			AuthorizationType string
			AuthParameters    struct {
				ApiKeyAuthParameters *struct{ ApiKeyName, ApiKeyValue string }
				BasicAuthParameters  *struct{ Username, Password string }
				OAuthParameters      *struct {
					AuthorizationEndpoint, HttpMethod string
					ClientParameters                  struct{ ClientID, ClientSecret string }
					OAuthHttpParameters               *fileParams
				}
				InvocationHttpParameters *fileParams
			}
		}
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("not JSON in the expected shape: %v", err)
	}
	out := make(map[string]Connection, len(doc.Connections))
	for key, in := range doc.Connections {
		a := in.AuthParameters
		c := Connection{Type: in.AuthorizationType, Invocation: a.InvocationHttpParameters.params()}
		switch {
		case a.ApiKeyAuthParameters != nil && c.Type == APIKey:
			c.APIKeyName, c.APIKeyValue = a.ApiKeyAuthParameters.ApiKeyName, a.ApiKeyAuthParameters.ApiKeyValue
		case a.BasicAuthParameters != nil && c.Type == Basic:
			c.Username, c.Password = a.BasicAuthParameters.Username, a.BasicAuthParameters.Password
		case a.OAuthParameters != nil && c.Type == OAuth:
			o := a.OAuthParameters
			c.OAuth = &OAuthParams{Endpoint: o.AuthorizationEndpoint, Method: o.HttpMethod,
				ClientID: o.ClientParameters.ClientID, ClientSecret: o.ClientParameters.ClientSecret, Params: o.OAuthHttpParameters.params()}
		}
		if err := c.check(); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		out[key] = c
	}
	return out, nil
}
