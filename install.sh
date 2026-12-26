#!/bin/sh
set -e
cd "$(dirname "$0")"
VERSION=$(git describe --tags --always --dirty)
go install -ldflags "-X main.version=$VERSION" .
echo "installed qcp $VERSION"
