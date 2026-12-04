#!/bin/sh
set -eu

# uname -m reports x86_64 in a Rosetta shell on Apple silicon.
if [ "$(uname -s)" != Darwin ] || [ "$(/usr/sbin/sysctl -n hw.optional.arm64 2>/dev/null)" != 1 ]; then
    echo "whatup has a binary only for macOS on Apple silicon." >&2
    exit 1
fi

url=https://github.com/paddo/whatup/releases/latest/download/whatup-aarch64-apple-darwin.tar.gz
bin="$HOME/.local/bin"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

curl -fsSL "$url" -o "$tmp/whatup.tar.gz"
mkdir -p "$bin"
tar -xzf "$tmp/whatup.tar.gz" -C "$tmp" whatup
# A rename gives the binary a new inode. macOS can kill a signed binary that was overwritten in place.
mv "$tmp/whatup" "$bin/whatup"

echo "Installed $bin/whatup"
case ":$PATH:" in
    *":$bin:"*) ;;
    *) echo "Add $bin to your PATH." ;;
esac
