# Regenerate protorpc.pb.go using the same toolchain versions recorded in the file header:
#   protoc-gen-go v1.31.0
#   protoc        v3.11.4
#
# Prerequisites (one-time):
#   1. protoc 3.11.4 win64 -> repo .tools/protoc-3.11.4/bin/protoc.exe
#   2. go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.31.0
#
# Usage (from this directory):
#   powershell -ExecutionPolicy Bypass -File gen_protorpc.ps1

$ErrorActionPreference = "Stop"
$dir = $PSScriptRoot
$ProtocExe = $null
for ($i = 0; $i -lt 10; $i++) {
    $candidate = Join-Path $dir ".tools\protoc-3.11.4\bin\protoc.exe"
    if (Test-Path $candidate) {
        $ProtocExe = $candidate
        $ProtocBin = Split-Path -Parent $ProtocExe
        break
    }
    $parent = Split-Path -Parent $dir
    if ($parent -eq $dir) { break }
    $dir = $parent
}
$GoBin = & go env GOPATH
$GoBin = Join-Path $GoBin "bin"

if (-not $ProtocExe) {
    Write-Error "protoc 3.11.4 not found. Place it at <repo>/.tools/protoc-3.11.4/bin/protoc.exe"
}
if (-not (Test-Path (Join-Path $GoBin "protoc-gen-go.exe"))) {
    Write-Error "protoc-gen-go not found. Run: go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.31.0"
}

$env:PATH = "$GoBin;$ProtocBin;" + $env:PATH
Set-Location $PSScriptRoot

Write-Host "protoc version:" (& protoc --version)
Write-Host "generating protorpc.pb.go ..."
protoc --go_out=. --go_opt=paths=source_relative protorpc.proto
Write-Host "done."
