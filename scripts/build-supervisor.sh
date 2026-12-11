#!/usr/bin/env bash
# Build the crush-supervisor Rust binary and stage it under dist/ for
# release packaging (see the `supervisor-assets` job in
# .github/workflows/release.yml, which tarballs the staged binary).
#
# Usage: scripts/build-supervisor.sh [target-triple]
#
# With no argument the binary is built for the host triple. With an
# argument it is built with `cargo build --target <triple>`; the caller
# is responsible for having that target's std installed (e.g.
# `rustup target add <triple>`) and, for cross-compilation, a suitable
# linker/C toolchain.

set -euo pipefail

usage() {
	cat <<'EOF'
Usage: scripts/build-supervisor.sh [target-triple]

Builds crush-supervisor in release mode (cargo build --release --locked
--manifest-path supervisor/Cargo.toml), strips the binary, stages it as
dist/crush-supervisor (dist/crush-supervisor.exe for windows-msvc/gnu
targets), and prints the staged path.

With no argument, builds for the host triple. Pass a target triple
(e.g. x86_64-unknown-linux-gnu) to cross-compile; its std must already
be installed (rustup target add <triple>).
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
	usage
	exit 0
fi

if [[ $# -gt 1 ]]; then
	echo "error: expected at most one argument (target triple)" >&2
	usage >&2
	exit 2
fi

# Build from the repository root regardless of the caller's cwd.
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

target="${1:-}"

# The target triple used for output naming: the explicit argument, or
# the host triple when building without --target.
effective_target="$target"
if [[ -z "$effective_target" ]]; then
	effective_target="$(rustc -vV | awk '/^host:/ {print $2}')"
fi

build_args=(--release --locked --manifest-path supervisor/Cargo.toml)
if [[ -n "$target" ]]; then
	build_args+=(--target "$target")
fi

cargo build "${build_args[@]}"

target_root="${CARGO_TARGET_DIR:-supervisor/target}"
if [[ -n "$target" ]]; then
	src_dir="${target_root}/${target}"
else
	src_dir="${target_root}"
fi

bin_name="crush-supervisor"
case "$effective_target" in
	*windows-msvc* | *windows-gnu*)
		bin_name="crush-supervisor.exe"
		;;
esac

src="${src_dir}/release/${bin_name}"
if [[ ! -f "$src" ]]; then
	echo "error: built binary not found at ${src}" >&2
	exit 1
fi

mkdir -p dist
cp "$src" "dist/${bin_name}"

if command -v strip >/dev/null 2>&1; then
	strip "dist/${bin_name}"
fi

echo "${PWD}/dist/${bin_name}"
