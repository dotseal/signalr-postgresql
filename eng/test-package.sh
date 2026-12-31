#!/usr/bin/env bash
# Packs the library and uses the package in an application, with the runtime and as a native executable.
# The same application built with the version before this one then takes the place of the second server.
# Needs Docker, the .NET 11 SDK, the .NET 10 runtime and a C compiler. Set PACKAGE_VERSION to pack another version.
set -euo pipefail
cd "$(dirname "$0")/.."

library=src/DotSeal.AspNetCore.SignalR.PostgreSQL
version=${PACKAGE_VERSION:-$(dotnet msbuild "$library" -getProperty:Version)}
previous=$(dotnet msbuild "$library" -getProperty:PackageValidationBaselineVersion)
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
# The version that the package is compared with, as it was published: not from the folder of this build.
build_previous() {
    cp -r "$app" "$work/previous"
    rm -f "$work/previous/NuGet.config"
    TestedVersion=$previous NUGET_PACKAGES=$work/previous-packages \
        dotnet build "$work/previous" -c Release -f net10.0 --source https://api.nuget.org/v3/index.json --artifacts-path "$work/previous-out"
}
build net10.0 & first=$!
build net11.0 & second=$!
build_previous & third=$!
wait "$first"
wait "$second"
wait "$third"

# The server that runs the scripts of the image listens only on its socket, so this waits for the final one.
for _ in $(seq 60); do
    if docker exec "$container" pg_isready -q -h 127.0.0.1; then break; fi
    sleep 1
done
port=$(docker port "$container" 5432/tcp | cut -d: -f2)
# Each framework has its own database, so that one doesn't receive the messages of the other.
run() {
    docker exec "$container" createdb -h 127.0.0.1 -U postgres "$1"
    export CONNECTION_STRING="Host=127.0.0.1;Port=$port;Username=postgres;Database=$1"
    for path in "" "$work/previous-out/bin/PackageTest/release_net10.0/PackageTest.dll"; do
        PREVIOUS=$path dotnet "$work/$1/bin/PackageTest/release_$1/PackageTest.dll"
        PREVIOUS=$path "$work/$1-native/out/PackageTest"
    done
}
run net10.0 & first=$!
run net11.0 & second=$!
wait "$first"
wait "$second"
