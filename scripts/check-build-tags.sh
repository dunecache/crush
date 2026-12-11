#!/usr/bin/env bash
# check-build-tags.sh verifies the optional-feature build tags.
#
# CI runs the default mode: a build plus targeted tests per tag, the
# feature-tag matrix for the provider gates (nobedrock/nogoogle), and the
# dependency assertions that the default (lite-only) build drops the
# generated SDK provider stack. The full matrix is the release gate:
# run with --all for one combined build with every tag plus the full
# test suite.
set -euo pipefail

export CGO_ENABLED=0 GOEXPERIMENT=greenteagc

# Build into a scratch file so tag checks never leave a `crush` binary in the
# working tree.
BUILD_OUT="$(mktemp)"
trap 'rm -f "$BUILD_OUT"' EXIT

ALL_TAGS="noq notelemetry noturtle nojs nogoogle nobedrock"

pkgs_for_tag() {
	case "$1" in
	noq | noturtle)
		echo "./internal/shell"
		;;
	notelemetry)
		echo "./internal/event"
		;;
	nojs)
		echo "./internal/codemode ./internal/agent/tools"
		;;
	nogoogle | nobedrock)
		echo "./internal/agent ./internal/message"
		;;
	*)
		echo ""
		;;
	esac
}

# existing_pkgs filters a package list down to packages that exist. A trailing
# `/...` pattern is checked against its base directory.
existing_pkgs() {
	local pkgs=""
	local pkg dir
	for pkg in $1; do
		dir="${pkg#./}"
		dir="${dir%/...}"
		if [ -d "$dir" ]; then
			pkgs="$pkgs $pkg"
		else
			echo "skipping missing package: $pkg" >&2
		fi
	done
	echo "$pkgs"
}

# check_no_sdk_deps asserts the provider stack really drops the generated
# SDK providers instead of merely not calling them. The lite stack is the
# only/default build now; Bedrock is served from the lite Anthropic
# provider reusing the AWS config chain, signer and eventstream decoder,
# so only the nobedrock combos must drop aws-sdk-go-v2/smithy-go. Always
# use the `./...` pattern: a bare `go list -deps` only walks the main
# package.
check_no_sdk_deps() {
	local deps

	echo "== go list -deps ./..."
	deps="$(go list -deps ./...)"
	if echo "$deps" | grep -E 'charmbracelet/openai-go|charm.land/fantasy/providers/|anthropics/anthropic-sdk-go|google.golang.org/(genai|grpc|protobuf)'; then
		echo "default build still links the generated SDK provider stack" >&2
		exit 1
	fi

	echo "== go list -deps -tags nobedrock ./..."
	deps="$(go list -deps -tags nobedrock ./...)"
	if echo "$deps" | grep -E 'charmbracelet/openai-go|charm.land/fantasy/providers/|anthropics/anthropic-sdk-go|google.golang.org/(genai|grpc|protobuf)|aws-sdk-go-v2|smithy-go'; then
		echo "nobedrock still links the Anthropic/Google/OpenAI/AWS SDK stack" >&2
		exit 1
	fi

	echo "== go list -deps -tags nobedrock,nogoogle ./..."
	deps="$(go list -deps -tags nobedrock,nogoogle ./...)"
	if echo "$deps" | grep -E 'charm.land/fantasy/providers/|anthropics/anthropic-sdk-go|charmbracelet/openai-go|aws-sdk-go-v2|smithy-go'; then
		echo "nobedrock,nogoogle still links the Anthropic/Google/OpenAI/AWS SDK stack" >&2
		exit 1
	fi
}

# check_features builds every provider feature combination, tests the
# lite packages, and asserts the dependency graph.
check_features() {
	local combo pkgs

	for combo in \
		"" \
		nobedrock \
		nogoogle \
		nobedrock,nogoogle; do
		if [ -n "$combo" ]; then
			echo "== go build -tags '$combo' ."
			go build -tags "$combo" -o "$BUILD_OUT" .
			echo "== go test -tags '$combo' ./internal/agent/parity ./internal/agent/liteprovider/anthropic"
			go test -tags "$combo" ./internal/agent/parity ./internal/agent/liteprovider/anthropic
		else
			echo "== go build ."
			go build -o "$BUILD_OUT" .
			echo "== go test ./internal/agent/parity ./internal/agent/liteprovider/anthropic"
			go test ./internal/agent/parity ./internal/agent/liteprovider/anthropic
		fi
	done

	pkgs="./internal/agent ./internal/agent/parity ./internal/message ./internal/agent/hyper ./internal/agent/liteprovider/..."
	pkgs="$(existing_pkgs "$pkgs")"
	echo "== go test $pkgs"
	# shellcheck disable=SC2086 # $pkgs is an intentional word list.
	go test $pkgs

	check_no_sdk_deps
}

mode="${1:-}"

if [ "$mode" = "--all" ]; then
	echo "== go build -tags '$ALL_TAGS' ."
	go build -tags "$ALL_TAGS" -o "$BUILD_OUT" .
	echo "== go test -tags '$ALL_TAGS' ./..."
	go test -tags "$ALL_TAGS" ./...
	check_no_sdk_deps
	exit 0
fi

if [ "$mode" = "--vet-only" ]; then
	for tag in $ALL_TAGS; do
		pkgs="$(existing_pkgs "$(pkgs_for_tag "$tag")")"
		echo "== go vet -tags $tag $pkgs"
		# shellcheck disable=SC2086 # $pkgs is an intentional word list.
		go vet -tags "$tag" $pkgs
	done
	echo "== go vet -tags '$ALL_TAGS' ./..."
	go vet -tags "$ALL_TAGS" ./...
	check_no_sdk_deps
	exit 0
fi

if [ -n "$mode" ]; then
	echo "usage: $0 [--vet-only|--all]" >&2
	exit 2
fi

for tag in $ALL_TAGS; do
	pkgs="$(existing_pkgs "$(pkgs_for_tag "$tag")")"
	echo "== go build -tags $tag ."
	go build -tags "$tag" -o "$BUILD_OUT" .
	echo "== go test -tags $tag $pkgs"
	# shellcheck disable=SC2086 # $pkgs is an intentional word list.
	go test -tags "$tag" $pkgs
done

check_features

echo "all build-tag checks passed"
