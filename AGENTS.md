# AGENTS.md

[CONTRIBUTING.md](CONTRIBUTING.md) has the rules for every contributor, with the commands to build and test. Read it before you change code. This file adds what coding agents have gotten wrong here.

If this file disagrees with the code, follow the code and tell the person you work for.

## Running tests

- While you work, run one class: `dotnet test --filter "FullyQualifiedName~MsgPackTests"`.
- Before you finish, run the whole suite without `-f`. The continuous integration runs .NET 10 and .NET 11 at the same time, and some failures only show up that way.

## Writing tests

- Prove that each new test can fail: remove the line it protects, watch the test fail, and put the line back. Say in the pull request that you did it.
- Wait for a new container by the log message of its process. The published port answers before the process is ready.

## Changing the library

- In a file with the header of the .NET Foundation, change only what the task needs. The file is a port, and staying close to the original makes it possible to compare them.
