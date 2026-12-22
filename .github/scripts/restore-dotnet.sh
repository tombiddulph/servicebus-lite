#!/usr/bin/env bash
set -Eeuo pipefail

dotnet restore "$@"
