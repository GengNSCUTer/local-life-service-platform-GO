#!/usr/bin/env bash
set -euo pipefail
version=${1:?Helm version is required}
destination=${2:?Installation directory is required}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
archive="helm-$version-linux-amd64.tar.gz"
curl -fsSL --retry 3 "https://get.helm.sh/$archive" -o "$work/$archive"
checksum=$(curl -fsSL --retry 3 "https://get.helm.sh/$archive.sha256")
(cd "$work" && printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c -)
mkdir -p "$destination"
tar -xzf "$work/$archive" -C "$destination" --strip-components=1 linux-amd64/helm
if [[ -n ${GITHUB_PATH:-} ]]; then printf '%s\n' "$destination" >> "$GITHUB_PATH"; fi
