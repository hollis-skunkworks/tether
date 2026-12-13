#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out=.build/Tether
mkdir -p "$out"
install -m 755 .build/tether-desk "$out/tether-desk"
install -m 755 launch.py "$out/Open Tether"
install -m 755 launch.py "$out/Stop Tether"
install -m 644 README.md "$out/README.md"
tar -C .build -czf .build/tether-preview-linux-x86_64.tar.gz Tether
