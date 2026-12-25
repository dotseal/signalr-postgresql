#!/usr/bin/env bash
# Packs the library and uses the package in an application, with the runtime and as a native executable.
# Needs Docker, the .NET 11 SDK, the .NET 10 runtime and a C compiler. Set PACKAGE_VERSION to pack another version.
set -euo pipefail
cd "$(dirname "$0")/.."

library=src/DotSeal.AspNetCore.SignalR.PostgreSQL
version=${PACKAGE_VERSION:-$(dotnet msbuild "$library" -getProperty:Version)}
work=$(mktemp -d)
container=
cleanup() {
    if [ -n "$container" ]; then docker rm -f "$container" > /dev/null; fi
    rm -rf "$work"
}
trap cleanup EXIT

rm -rf artifacts/package
dotnet pack "$library" -c Release -p:Version="$version" -o artifacts/package

# Reachable only from this machine, and gone at the end.
container=$(docker run -d -e POSTGRES_HOST_AUTH_METHOD=trust -p 127.0.0.1::5432 "postgres:${POSTGRES_VERSION:-19.0}")

# A cache of its own: a package of the same version from an earlier run is never used.
export NUGET_PACKAGES=$work/packages TestedVersion=$version
app=test/PackageTest
build() {
    dotnet build "$app" -c Release -f "$1" --artifacts-path "$work/$1"
    dotnet publish "$app" -c Release -f "$1" --use-current-runtime -p:PublishAot=true --artifacts-path "$work/$1-native" -o "$work/$1-native/out"
}
build net10.0 & first=$!
build net11.0 & second=$!
wait "$first"
wait "$second"

# The server that runs the scripts of the image listens only on its socket, so this waits for the final one.
for _ in $(seq 60); do
    if docker exec "$container" pg_isready -q -h 127.0.0.1; then break; fi
    sleep 1
done
CONNECTION_STRING="Host=127.0.0.1;Port=$(docker port "$container" 5432/tcp | cut -d: -f2);Username=postgres;Database=postgres"
export CONNECTION_STRING
for framework in net10.0 net11.0; do
    echo "$framework"
    dotnet "$work/$framework/bin/PackageTest/release_$framework/PackageTest.dll"
    "$work/$framework-native/out/PackageTest"
done
