#!/usr/bin/env bash
# Development build against a sibling checkout. Keep candidate modules and
# SDK packages confined to the ignored build directory.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
mods=$(cd "${1:-$here/../../manifold-modules}" && pwd)
test -f "$mods/modules/chat/web/sources.ts" || { echo "Use a checkout with multi-source Agent Chat." >&2; exit 1; }
export GOWORK=off
build="$here/.build"
mkdir -p "$build"
sdk=$(cd "$mods" && go list -m -f '{{.Dir}}' github.com/hollis-labs/surface)
version=$(cd "$mods" && go list -m -f '{{.Version}}' github.com/hollis-labs/surface)
test -f "$sdk/package-lock.json" || { echo "Surface SDK missing" >&2; exit 1; }
packs=${SURFACE_PACKS:-$build/packs-$version}
if [[ -z ${SURFACE_PACKS:-} && ! -f "$packs/.complete" ]]; then
  mkdir -p "$build/sdk-$version" "$packs"
  cp -R "$sdk/." "$build/sdk-$version/"
  chmod -R u+w "$build/sdk-$version"
  (
    cd "$build/sdk-$version"
    npm ci --no-audit --no-fund
    npm run build:packages
    for package in chat cards genui theme page ui; do
      npm pack "./packages/$package" --pack-destination "$packs" --silent
    done
    touch "$packs/.complete"
  )
fi
packs=$(cd "$packs" && pwd)
if [[ ! -x "$build/bin/manifold" ]]; then
  GOBIN="$build/bin" go install github.com/hollis-labs/manifold/cmd/manifold@v0.1.0
fi
cd "$build"
cp "$mods/go.mod" "$mods/go.sum" .
go mod edit -module=github.com/hollis-skunkworks/tether/desk \
  -require=github.com/hollis-labs/manifold-modules@v0.1.0 \
  -replace="github.com/hollis-labs/manifold-modules=$mods"
cp -R "$here/cmd" "$here/src" "$here/index.html" "$here/vite.config.mjs" .
./bin/manifold generate -f cmd/tether-desk/manifold.yaml
# The SDK and registry must be from the exact Go module version.
cp "$sdk/package.json" "$sdk/package-lock.json" .
npm ci --ignore-scripts --no-audit --no-fund
npm install --ignore-scripts --no-audit --no-fund --no-save "$packs"/hollis-labs-surface-*-"${version#v}".tgz
ui=node_modules/.bin/surface-ui
registry="$sdk/registry/r"
"$ui" init --dir src/components/ui --registry "$registry"
mapfile -t items < <(node -e 'for(const item of new Set(["theme",...require("./node_modules/@hollis-labs/surface-page/dist/registry-items.json"), ...require("./web/src/generated/tether-desk.sources.json").registryItems]))console.log(item)')
"$ui" add "${items[@]}" --registry "$registry"
"$ui" verify --registry "$registry"
# Limit Tailwind scanning to the selected module.
mkdir -p chat-source
cp -R "$mods/modules/chat/web/." chat-source/
node_modules/.bin/vite build
go build -mod=mod -buildvcs=false -trimpath -ldflags="-s -w" -o tether-desk ./cmd/tether-desk
echo "Built $build/tether-desk"
