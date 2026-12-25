#!/bin/bash
set -euo pipefail
version=${1:?version required}
out=${2:?empty output directory required}
mkdir -p "$out"
test -z "$(ls -A "$out")"
export CGO_ENABLED=0 GOARCH=amd64
build() {
  GOOS="$1" go build -trimpath -ldflags "-s -w -X main.version=$version" -o "$out/$2" "./cmd/${2%.exe}"
}
build linux backupzit-server
build linux backupzit-agent
build windows backupzit-agent.exe
build windows backupzit-recovery.exe
cp cmd/backupzit-recovery/backupzit-recovery.exe.manifest LICENSE THIRD_PARTY_LICENSES.txt GLACIER-RU.md packaging/glacier/compose.glacier.yml "$out/"
cd "$out"
sha256sum * > SHA256SUMS
python3 -m zipfile -c BackupZit-Glacier-amd64.zip *
mkdir -m 700 data
