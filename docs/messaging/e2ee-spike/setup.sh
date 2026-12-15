#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
root=$PWD
[[ "$(uname -s)/$(uname -m)" == "Linux/x86_64" ]] || { echo 'Run this harness on x86_64 Linux.' >&2; exit 1; }
python3 -m venv .venv
.venv/bin/python -m pip --disable-pip-version-check install -r requirements.txt
mkdir -p dart/libs dart-home
download() {
  local url=$1 path=$2 sha=$3
  if [[ ! -s "$path" ]]; then curl --fail --silent --show-error --location "$url" --output "$path"; fi
  printf '%s  %s\n' "$sha" "$path" | sha256sum -c
}
download https://storage.googleapis.com/dart-archive/channels/stable/release/3.14.3/sdk/dartsdk-linux-x64-release.zip dart.zip 648ebde962aab334099dcb5f9bbbce7c58e7b89a343ae8b28290c9723bfabe02
download https://storage.googleapis.com/chrome-for-testing-public/159.0.8154.59/linux64/chrome-headless-shell-linux64.zip chrome.zip 175781202ddace36fc99c5f7ea3d610bb43a6e0bebe318ac61fd4480b0d3f693
download https://github.com/famedly/dart-vodozemac/releases/download/v0.10.0/libvodozemac_bindings_dart-linux-x64.so dart/libs/libvodozemac_bindings_dart.so 64192d1bac134fa0e40cf468a73c4b10dd84f8e218fe5d6b9ed2643e46b60e26
unzip -qo dart.zip
unzip -qo chrome.zip
sqlite=$(ldconfig -p | awk '/libsqlite3\.so\.0 / {p=$NF} END {print p}')
test -n "$sqlite"
ln -sfn "$sqlite" dart/libs/libsqlite3.so
(cd dart
  HOME="$root/dart-home" PUB_CACHE="$root/pub" DART_SUPPRESS_ANALYTICS=true ../dart-sdk/bin/dart pub get --enforce-lockfile
)
(cd web
  npm_config_cache="$root/npm-cache" npm ci --ignore-scripts --no-audit --no-fund
  node_modules/.bin/esbuild client.js --bundle --platform=browser --format=esm --outfile=client.bundle.js
)
(cd server
  if [[ ! -f homeserver.yaml ]]; then
    ../.venv/bin/python -m synapse.app.homeserver --server-name sadafm.test --config-path homeserver.yaml --generate-config --report-stats=no
    ../.venv/bin/python configure.py
  fi
)
