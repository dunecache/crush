//go:build !nobedrock

package anthropic

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"charm.land/fantasy"
)

func newTestBedrockModel(t *testing.T, handler http.HandlerFunc) fantasy.LanguageModel {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)

	provider, err := New(
		WithAPIKey("test-bearer"),
		WithBaseURL(server.URL),
		WithHeaders(map[string]string{"X-Provider": "bedrock-test"}),
		WithBedrock("eu-west-1"),
		WithName(BedrockName),
	)
	require.NoError(t, err)
	model, err := provider.LanguageModel(context.Background(), "us.anthropic.claude-sonnet-4-20250514-v1:0")
	require.NoError(t, err)
	return model
}

func TestBedrockGenerateRewrite(t *testing.T) {
	t.Parallel()

	var capturedBody map[string]any
	var gotPath, gotAuth, gotBeta, gotProvider string
	handler := func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotBeta = r.Header.Get("anthropic-beta")
		gotProvider = r.Header.Get("X-Provider")
		require.NoError(t, json.NewDecoder(r.Body).Decode(&capturedBody))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg_bedrock","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}}`))
	}
	model := newTestBedrockModel(t, handler)

	disableParallel := true
	choiceAuto := fantasy.ToolChoiceAuto
	_, err := model.Generate(context.Background(), fantasy.Call{
		Prompt:     fantasy.Prompt{fantasy.NewUserMessage("hello")},
		Headers:    map[string]string{"anthropic-beta": "interleaved-thinking-2025-05-14"},
		Tools:      []fantasy.Tool{fantasy.FunctionTool{Name: "fn", Description: "does", InputSchema: map[string]any{"type": "object"}}},
		ToolChoice: &choiceAuto,
		ProviderOptions: fantasy.ProviderOptions{
			Name: &ProviderOptions{DisableParallelToolUse: &disableParallel, ExtraBody: map[string]any{"custom": "x"}},
		},
	})
	require.NoError(t, err)

	assert.Equal(t, "/model/us.anthropic.claude-sonnet-4-20250514-v1:0/invoke", gotPath)
	assert.Equal(t, "Bearer test-bearer", gotAuth)
	assert.Equal(t, "", gotBeta)
	assert.Equal(t, "bedrock-test", gotProvider, "provider headers must survive the Bedrock send path")
	_, hasModel := capturedBody["model"]
	assert.False(t, hasModel)
	_, hasStream := capturedBody["stream"]
	assert.False(t, hasStream)
	assert.Equal(t, bedrockVersion, capturedBody["anthropic_version"])
	assert.Equal(t, []any{"interleaved-thinking-2025-05-14"}, capturedBody["anthropic_beta"])
	assert.Equal(t, "x", capturedBody["custom"])
	toolChoice, _ := capturedBody["tool_choice"].(map[string]any)
	_, hasParallel := toolChoice["disable_parallel_tool_use"]
	assert.False(t, hasParallel, "Bedrock must omit disable_parallel_tool_use")
}

func TestBedrockExtraBodyUnderBedrockKey(t *testing.T) {
	t.Parallel()

	var capturedBody map[string]any
	handler := func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&capturedBody))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg_bedrock","content":[],"stop_reason":"end_turn","usage":{}}`))
	}
	model := newTestBedrockModel(t, handler)

	_, err := model.Generate(context.Background(), fantasy.Call{
		Prompt: fantasy.Prompt{fantasy.NewUserMessage("hello")},
		ProviderOptions: fantasy.ProviderOptions{
			BedrockName: &ProviderOptions{ExtraBody: map[string]any{"bedrock_custom": "y"}},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "y", capturedBody["bedrock_custom"])
}

func encodeEventStreamMessage(t *testing.T, msg eventstream.Message) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := eventstream.NewEncoder()
	require.NoError(t, enc.Encode(&buf, msg))
	return buf.Bytes()
}

func TestBedrockStreamTranslatesEventStream(t *testing.T) {
	t.Parallel()

	eventJSON := `{"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":5,"output_tokens":1}}}`
	chunkPayload, err := json.Marshal(map[string]any{
		"bytes": base64.StdEncoding.EncodeToString([]byte(eventJSON)),
		"p":     "",
	})
	require.NoError(t, err)

	var frames []byte
	frames = append(frames, encodeEventStreamMessage(t, eventstream.Message{
		Headers: eventstream.Headers{
			{Name: ":message-type", Value: eventstream.StringValue("event")},
			{Name: ":event-type", Value: eventstream.StringValue("chunk")},
			{Name: ":content-type", Value: eventstream.StringValue("application/json")},
		},
		Payload: chunkPayload,
	})...)
	stopJSON := `{"type":"message_stop"}`
	stopPayload, err := json.Marshal(map[string]any{
		"bytes": base64.StdEncoding.EncodeToString([]byte(stopJSON)),
		"p":     "",
	})
	require.NoError(t, err)
	frames = append(frames, encodeEventStreamMessage(t, eventstream.Message{
		Headers: eventstream.Headers{
			{Name: ":message-type", Value: eventstream.StringValue("event")},
			{Name: ":event-type", Value: eventstream.StringValue("chunk")},
			{Name: ":content-type", Value: eventstream.StringValue("application/json")},
		},
		Payload: stopPayload,
	})...)

	handler := func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.URL.Path, "invoke-with-response-stream")
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(frames)
	}
	model := newTestBedrockModel(t, handler)

	parts := collectStream(t, model)
	require.NotEmpty(t, parts)
	assert.Equal(t, fantasy.StreamPartTypeKeepalive, parts[0].Type)
	raw, err := io.ReadAll(newSSETranslatingBodyForTest(frames))
	require.NoError(t, err)
	assert.Contains(t, string(raw), "event: message_start")
	assert.Contains(t, string(raw), "event: message_stop")
}

func newSSETranslatingBodyForTest(frames []byte) io.Reader {
	return &sseTranslatingBody{rc: io.NopCloser(bytes.NewReader(frames)), decoder: eventstream.NewDecoder()}
}

func TestBedrockStreamExceptionTranslatesToError(t *testing.T) {
	t.Parallel()

	payload, err := json.Marshal(map[string]any{"message": "throttled"})
	require.NoError(t, err)
	frames := encodeEventStreamMessage(t, eventstream.Message{
		Headers: eventstream.Headers{
			{Name: ":message-type", Value: eventstream.StringValue("exception")},
			{Name: ":exception-type", Value: eventstream.StringValue("ThrottlingException")},
			{Name: ":content-type", Value: eventstream.StringValue("application/json")},
		},
		Payload: payload,
	})

	raw, err := io.ReadAll(newSSETranslatingBodyForTest(frames))
	require.NoError(t, err)
	assert.Contains(t, string(raw), "event: error")
	assert.Contains(t, string(raw), "ThrottlingException")
	assert.Contains(t, string(raw), "throttled")
}

func TestBedrockBetasHelper(t *testing.T) {
	t.Parallel()

	h := http.Header{}
	h.Set("anthropic-beta", "a, b")
	h.Add("anthropic-beta", "c")
	assert.Equal(t, []string{"a", "b", "c"}, bedrockBetas(h))
	assert.True(t, strings.Contains("x", "x"))
}

func TestBedrockSigV4SkipsFirstPartyHeaders(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")

	var gotAuth, gotVersion, gotAPIKey string
	handler := func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotVersion = r.Header.Get("anthropic-version")
		gotAPIKey = r.Header.Get("x-api-key")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{}}`))
	}
	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)

	provider, err := New(
		WithBaseURL(server.URL),
		WithBedrock("us-east-1"),
		WithName(BedrockName),
	)
	require.NoError(t, err)
	model, err := provider.LanguageModel(context.Background(), "us.anthropic.claude-sonnet-4-20250514-v1:0")
	require.NoError(t, err)

	_, err = model.Generate(context.Background(), fantasy.Call{
		Prompt: fantasy.Prompt{fantasy.NewUserMessage("hello")},
	})
	require.NoError(t, err)

	require.Empty(t, gotVersion, "Bedrock must not send anthropic-version")
	require.Empty(t, gotAPIKey, "Bedrock must not send x-api-key")
	require.Contains(t, gotAuth, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
	require.Contains(t, gotAuth, "/us-east-1/bedrock/aws4_request")
	require.Contains(t, gotAuth, "x-amz-date")
	require.Contains(t, gotAuth, "Signature=")
}
