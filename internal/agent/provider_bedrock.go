//go:build !nobedrock

package agent

import (
	"os"

	"charm.land/catwalk/v3/pkg/catwalk"
	"charm.land/fantasy"
	lpbedrock "github.com/charmbracelet/crush/internal/agent/liteprovider/anthropic"
	"github.com/charmbracelet/crush/internal/log"
)

// bedrockProviderName is the fantasy provider key for AWS Bedrock. It is a
// feature gate: builds with the nobedrock tag exclude this provider. Under
// the lite Anthropic provider serves Bedrock directly; the
// AWS credential chain and SigV4 signing stay in aws-sdk-go-v2/config and
// aws/signer/v4, reused rather than reimplemented.
const bedrockProviderName = lpbedrock.BedrockName

func (c *coordinator) buildBedrockProvider(apiKey string, headers map[string]string, providerID string) (fantasy.Provider, error) {
	opts := []lpbedrock.Option{
		lpbedrock.WithName(bedrockProviderName),
	}
	if c.cfg.Config().Options.Debug {
		opts = append(opts, lpbedrock.WithHTTPClient(log.NewHTTPClient()))
	}
	if len(headers) > 0 {
		opts = append(opts, lpbedrock.WithHeaders(headers))
	}

	switch {
	case apiKey != "":
		opts = append(opts, lpbedrock.WithAPIKey(apiKey))
	case os.Getenv("AWS_BEARER_TOKEN_BEDROCK") != "":
		opts = append(opts, lpbedrock.WithAPIKey(os.Getenv("AWS_BEARER_TOKEN_BEDROCK")))
	default:
		// Skip, let the lite provider resolve the AWS config chain.
	}

	switch providerID {
	case string(catwalk.InferenceProviderBedrockEurope):
		opts = append(opts, lpbedrock.WithBedrock("eu-west-1"))
	default:
		opts = append(opts, lpbedrock.WithBedrock(""))
	}

	return lpbedrock.New(opts...)
}
