#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
: "${WASI_SDK_PATH:?Set WASI_SDK_PATH to the WASI SDK directory}"

version=0.18.0
checksum=28bcd89aa3683fd2a946537e5ce3f11cc46b5cbf3383c7561aaef3df5ff9f1dd
mkdir -p target
archive="target/quickjs-ng-${version}.tar.gz"
if [ ! -f "$archive" ]; then
    curl -fsSL --retry 2 "https://codeload.github.com/quickjs-ng/quickjs/tar.gz/refs/tags/v${version}" -o "$archive.tmp"
    mv "$archive.tmp" "$archive"
fi
if command -v sha256sum >/dev/null 2>&1; then
    printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c -
else
    printf '%s  %s\n' "$checksum" "$archive" | shasum -a 256 -c -
fi
build_dir=$(mktemp -d target/guest.XXXXXX)
trap 'rm -rf "$build_dir"' EXIT
tar -xzf "$archive" -C "$build_dir"
qjs="$build_dir/quickjs-${version}"

"$WASI_SDK_PATH/bin/clang" --target=wasm32-wasip1 -mexec-model=reactor \
    -O2 -D_GNU_SOURCE -fno-exceptions -I"$qjs" \
    -Wl,-z,stack-size=1048576 -Wl,--max-memory=67108864 -Wl,--strip-all \
    -Wl,--export=source_address -Wl,--export=result_address -Wl,--export=evaluate \
    guest/guest.c "$qjs/quickjs.c" "$qjs/dtoa.c" "$qjs/libregexp.c" "$qjs/libunicode.c" \
    -o "$build_dir/guest.wasm"
mv "$build_dir/guest.wasm" target/guest.wasm
