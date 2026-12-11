//go:build !nobedrock

package anthropic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream/eventstreamapi"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"

	"charm.land/fantasy"
)

// BedrockName is the fantasy provider key for AWS Bedrock. The coordinator
// keys Bedrock provider options under this name, matching
// fantasy/providers/bedrock.
const BedrockName = "bedrock"

// bedrockVersion is the anthropic_version value Bedrock expects in the body.
const bedrockVersion = "bedrock-2023-05-31"

type eventstreamChunk struct {
	Bytes string `json:"bytes"`
	P     string `json:"p"`
}

// bedrockAuth holds the resolved AWS configuration for one Bedrock
// request. bearer is non-nil when the request authenticates with a bearer
// token; otherwise cfg supplies SigV4 credentials.
type bedrockAuth struct {
	bearer string
	cfg    awssdk.Config
	region string
}

// resolveBedrockAuth mirrors fantasy's anthropic provider: an explicit API
// key (or skipAuth) wins and becomes a bearer token, otherwise the default
// AWS config chain supplies SigV4 credentials with any SSO bearer token
// provider cleared so Bedrock never receives it.
func (a languageModel) resolveBedrockAuth(ctx context.Context) (*bedrockAuth, error) {
	region := a.options.bedrockRegion

	if a.options.skipAuth {
		return &bedrockAuth{bearer: "dummy-token", region: a.resolveBedrockRegion(ctx, region)}, nil
	}
	if a.options.apiKey != "" {
		return &bedrockAuth{bearer: a.options.apiKey, region: a.resolveBedrockRegion(ctx, region)}, nil
	}
	if token := os.Getenv("AWS_BEARER_TOKEN_BEDROCK"); token != "" {
		return &bedrockAuth{bearer: token, region: a.resolveBedrockRegion(ctx, region)}, nil
	}

	var loadOpts []func(*awsconfig.LoadOptions) error
	if region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load AWS config for bedrock: %w", err)
	}
	// Match fantasy: clear the bearer provider so an SSO token cache entry
	// is never sent to Bedrock; SigV4 credentials win. The explicit
	// AWS_BEARER_TOKEN_BEDROCK bearer above already took precedence, and
	// bedrock.WithConfig would re-derive it from cfg when present.
	cfg.BearerAuthTokenProvider = nil
	cfg.Region = bedrockRegionOr(cfg.Region, region)
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Credentials == nil {
		return nil, errors.New("bedrock: no AWS credentials available; set AWS_BEARER_TOKEN_BEDROCK or configure the AWS credential chain")
	}
	return &bedrockAuth{cfg: cfg, region: cfg.Region}, nil
}

// resolveBedrockRegion mirrors the SDK's region lookup
// (option, AWS_REGION, AWS_DEFAULT_REGION, profile region, us-east-1) for
// the bearer and skip-auth paths that never load the AWS config chain.
func (a languageModel) resolveBedrockRegion(ctx context.Context, region string) string {
	for _, v := range []string{region, os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION")} {
		if v != "" {
			return v
		}
	}
	if cfg, err := awsconfig.LoadDefaultConfig(ctx); err == nil && cfg.Region != "" {
		return cfg.Region
	}
	return "us-east-1"
}

func bedrockRegionOr(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (a languageModel) sendBedrock(ctx context.Context, call fantasy.Call, params *messagesRequest, stream bool) (*http.Response, error) {
	auth, err := a.resolveBedrockAuth(ctx)
	if err != nil {
		return nil, err
	}

	encoded, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("marshal bedrock request: %w", err)
	}
	var body map[string]any
	if err := json.Unmarshal(encoded, &body); err != nil {
		return nil, fmt.Errorf("marshal bedrock request: %w", err)
	}
	model, _ := body["model"].(string)
	delete(body, "model")
	streamFlag, _ := body["stream"].(bool)
	delete(body, "stream")
	if _, ok := body["anthropic_version"]; !ok {
		body["anthropic_version"] = bedrockVersion
	}

	method := "invoke"
	if stream || streamFlag {
		method = "invoke-with-response-stream"
	}

	region := bedrockRegionOr(a.options.bedrockRegion, auth.region, "us-east-1")

	base := a.baseURL
	if base == "" {
		base = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", region)
	}
	u, err := url.Parse(strings.TrimRight(base, "/"))
	if err != nil {
		return nil, fmt.Errorf("parse bedrock base URL: %w", err)
	}
	// ARNs use ':' and '/', both valid path characters, so setting Path
	// alone preserves them and url.String escapes anything else.
	u.Path = fmt.Sprintf("/model/%s/%s", model, method)
	u.RawPath = ""

	headers := a.client.Headers(callHeaders(call))

	// Bedrock rejects the anthropic-beta header; the SDK middleware moves
	// betas into the body field anthropic_beta.
	if betas := bedrockBetas(headers); len(betas) > 0 {
		body["anthropic_beta"] = betas
		headers.Del("anthropic-beta")
	}

	// Merge extra body before signing so the signature covers the final
	// body bytes, matching the SDK middleware ordering.
	if extra := callExtraBody(call); len(extra) > 0 {
		for k, v := range extra {
			body[k] = v
		}
	}

	finalBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal bedrock request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(finalBody))
	if err != nil {
		return nil, err
	}
	httpReq.Header = headers
	if httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	httpReq.ContentLength = int64(len(finalBody))

	// auth is computed over the final request. Bearer wins over SigV4,
	// mirroring the SDK resolveAuth order.
	if auth.bearer != "" {
		httpReq.Header.Set("Authorization", "Bearer "+auth.bearer)
	} else {
		creds, err := auth.cfg.Credentials.Retrieve(ctx)
		if err != nil {
			return nil, fmt.Errorf("retrieve AWS credentials for bedrock: %w", err)
		}
		hash := sha256.Sum256(finalBody)
		signer := v4.NewSigner()
		if err := signer.SignHTTP(ctx, creds, httpReq, hex.EncodeToString(hash[:]), "bedrock", auth.region, time.Now()); err != nil {
			return nil, fmt.Errorf("sign bedrock request: %w", err)
		}
	}

	client := a.client.HTTPClient()
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, errorFromResponse(resp)
	}

	if mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); resp.StatusCode < 400 && mediaType == "application/vnd.amazon.eventstream" {
		resp.Body = &sseTranslatingBody{rc: resp.Body, decoder: eventstream.NewDecoder()}
		resp.Header.Set("Content-Type", "text/event-stream")
		resp.Header.Del("Content-Length")
		resp.ContentLength = -1
	}
	return resp, nil
}

func bedrockBetas(headers http.Header) []string {
	var betas []string
	for _, value := range headers.Values("anthropic-beta") {
		for _, beta := range strings.Split(value, ",") {
			if beta = strings.TrimSpace(beta); beta != "" {
				betas = append(betas, beta)
			}
		}
	}
	return betas
}

// sseTranslatingBody converts an AWS binary EventStream response body into
// SSE wire format (text/event-stream), so stream consumers observe the
// same response shape on Bedrock as on the first-party API. It mirrors the
// Anthropic SDK bedrock middleware translator; the decoder itself is the
// upstream aws-sdk-go-v2 eventstream decoder.
type sseTranslatingBody struct {
	decoder *eventstream.Decoder

	rc  io.ReadCloser
	buf bytes.Buffer
	err error
}

func (b *sseTranslatingBody) Read(p []byte) (int, error) {
	// Buffered SSE bytes must drain before a translation error surfaces, so
	// events decoded ahead of a malformed frame still reach the consumer.
	for b.buf.Len() == 0 {
		if b.err != nil {
			return 0, b.err
		}

		msg, err := b.decoder.Decode(b.rc, nil)
		if err != nil {
			b.err = err
			continue
		}
		b.translate(msg)
	}
	return b.buf.Read(p)
}

func (b *sseTranslatingBody) Close() error {
	return b.rc.Close()
}

func (b *sseTranslatingBody) translate(msg eventstream.Message) {
	messageType := msg.Headers.Get(eventstreamapi.MessageTypeHeader)
	if messageType == nil {
		b.err = fmt.Errorf("%s event header not present", eventstreamapi.MessageTypeHeader)
		return
	}

	switch messageType.String() {
	case eventstreamapi.EventMessageType:
		eventType := msg.Headers.Get(eventstreamapi.EventTypeHeader)
		if eventType == nil {
			b.err = fmt.Errorf("%s event header not present", eventstreamapi.EventTypeHeader)
			return
		}

		if eventType.String() == "chunk" {
			chunk := eventstreamChunk{}
			err := json.Unmarshal(msg.Payload, &chunk)
			if err != nil {
				b.err = err
				return
			}
			decoded, err := base64.StdEncoding.DecodeString(chunk.Bytes)
			if err != nil {
				b.err = err
				return
			}
			var probe struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal(decoded, &probe)
			b.emit(probe.Type, decoded)
		}

	case eventstreamapi.ExceptionMessageType:
		exceptionType := msg.Headers.Get(eventstreamapi.ExceptionTypeHeader)
		if exceptionType == nil {
			b.err = fmt.Errorf("%s event header not present", eventstreamapi.ExceptionTypeHeader)
			return
		}

		var errInfo struct {
			Code    string `json:"code"`
			Type    string `json:"__type"`
			Message string `json:"message"`
		}
		err := json.Unmarshal(msg.Payload, &errInfo)
		if err != nil && err != io.EOF {
			b.err = fmt.Errorf("received exception %s: parsing exception payload failed: %w", exceptionType.String(), err)
			return
		}

		errorCode := "UnknownError"
		errorMessage := errorCode
		if ev := exceptionType.String(); len(ev) > 0 {
			errorCode = ev
		} else if len(errInfo.Code) > 0 {
			errorCode = errInfo.Code
		} else if len(errInfo.Type) > 0 {
			errorCode = errInfo.Type
		}

		if len(errInfo.Message) > 0 {
			errorMessage = errInfo.Message
		}
		b.emitError(errorCode, errorMessage)

	case eventstreamapi.ErrorMessageType:
		errorCode := "UnknownError"
		errorMessage := errorCode
		if header := msg.Headers.Get(eventstreamapi.ErrorCodeHeader); header != nil {
			errorCode = header.String()
		}
		if header := msg.Headers.Get(eventstreamapi.ErrorMessageHeader); header != nil {
			errorMessage = header.String()
		}
		b.emitError(errorCode, errorMessage)
	}
}

// emitError emits an SSE error event shaped like the first-party API's, so
// stream consumers surface Bedrock stream errors as API errors.
func (b *sseTranslatingBody) emitError(errorType, message string) {
	data, _ := marshalSSEError(errorType, message)
	b.emit("error", data)
}

func marshalSSEError(errorType, message string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errorType,
			"message": message,
		},
	})
}

func (b *sseTranslatingBody) emit(eventType string, data []byte) {
	b.buf.WriteString("event: ")
	b.buf.WriteString(eventType)
	b.buf.WriteByte('\n')
	// The SSE format carries one "data:" line per payload line; consumers
	// rejoin multi-line data with '\n'. API event JSON contains no raw
	// newlines, but split defensively to keep the framing valid either way.
	for _, line := range bytes.Split(data, []byte("\n")) {
		b.buf.WriteString("data: ")
		b.buf.Write(line)
		b.buf.WriteByte('\n')
	}
	b.buf.WriteByte('\n')
}
