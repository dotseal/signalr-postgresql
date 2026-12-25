#!/usr/bin/env bash
# Prints version=<version> for a tag, and fails if the tag isn't for the version in the project.
# v0.1.0 and v0.1.0-preview.1 are tags of a project at 0.1.0.
set -euo pipefail
cd "$(dirname "$0")/.."

tag=$1
prefix=$(dotnet msbuild src/DotSeal.AspNetCore.SignalR.PostgreSQL -getProperty:VersionPrefix)
if ! [[ $tag =~ ^v([0-9]+\.[0-9]+\.[0-9]+)(-[0-9A-Za-z.-]+)?$ ]] || [ "${BASH_REMATCH[1]}" != "$prefix" ]; then
    echo "The tag $tag isn't a version of $prefix." >&2
    exit 1
fi
echo "version=${tag#v}"
