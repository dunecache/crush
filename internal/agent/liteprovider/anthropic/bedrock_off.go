//go:build nobedrock

package anthropic

import (
	"context"
	"errors"
	"net/http"

	"charm.land/fantasy"
)

// BedrockName is the fantasy provider key for AWS Bedrock, kept for
// routing and extra-body lookups even when Bedrock support is excluded.
const BedrockName = "bedrock"

// sendBedrock is unreachable when Bedrock support is excluded at build time.
func (languageModel) sendBedrock(context.Context, fantasy.Call, *messagesRequest, bool) (*http.Response, error) {
	return nil, errors.New("bedrock provider disabled at build time (rebuild without -tags nobedrock)")
}
