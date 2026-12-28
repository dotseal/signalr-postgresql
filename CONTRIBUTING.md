# Contributing

You can contribute with issues and pull requests. Reporting a problem you ran into is already a great way to contribute.

This repository follows the practices of the .NET repositories, such as [dotnet/runtime](https://github.com/dotnet/runtime/blob/main/CONTRIBUTING.md) and [dotnet/aspnetcore](https://github.com/dotnet/aspnetcore/blob/main/CONTRIBUTING.md), wherever they make sense here. It is an independent project: it belongs neither to Microsoft nor to the .NET Foundation, and there is no contributor license agreement to sign.

## Report an issue

Report vulnerabilities privately, as [SECURITY.md](SECURITY.md) says, and never in an issue.

Search the [open issues](https://github.com/dotseal/signalr-postgresql/issues) first. If yours is there, add what you know to it.

A good bug report has:

- a short description of the problem;
- a minimal reproduction: the smallest application that shows it;
- what you expected, and what happened instead;
- the versions of the package, .NET, Npgsql and PostgreSQL, the `ChannelMode`, and any pooler between them;
- the log of the category `DotSeal.AspNetCore.SignalR.PostgreSQL`, without connection strings.

## Before you write code

Open an issue and wait for an agreement before you work on anything larger than a small fix. That avoids work that can't be merged.

- **DO** follow the style of the file you are changing.
- **DO** add tests. For a bug, start with the test that shows it.
- **DO** keep the pull request small and about one thing.
- **DON'T** send pull requests that only change style.
- **DON'T** change the public API, the message format or the channels without an agreement in an issue. Servers with different patch versions have to work together. [docs/architecture.md](docs/architecture.md) explains these decisions.
- **DON'T** add code you didn't write without saying where it comes from. Its license has to allow it, its header stays, and [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt) has to mention it.

Files ported from ASP.NET Core keep the header of the .NET Foundation. New files have none.

## Contributions made with AI

You can use AI tools. A person has to understand the change and answer for it.

Say in the pull request whether you used AI. Yes or no is enough: you don't need to say where or how.

The maintainers use AI on this project too, and follow these same rules. [AGENTS.md](AGENTS.md) has the guidance for coding agents.

## Build and test

You need the .NET 11 SDK, the .NET 10 runtime and Docker, which the integration tests use to start PostgreSQL.

```bash
dotnet test -p:NpgsqlVersion=10.0.4
dotnet test -p:NpgsqlVersion=11.0.0
dotnet format --verify-no-changes
eng/test-package.sh
```

`POSTGRES_VERSION` chooses the version of PostgreSQL; the default is 19.0. The last command packs the library and uses the package in an application, also as a native executable, so it needs a C compiler and Bash. The continuous integration runs all of them: the tests with PostgreSQL 15 and 19, and the package with 19.

Warnings are errors. A change to the public API also changes `PublicAPI.Unshipped.txt`; the analyzer offers the fix.

## Commit messages

```
Summarize the change in 50 characters or less

Provide more detail after the first line. Leave one blank line below the
summary and wrap all lines at 72 characters or less.

If the change fixes an issue, leave another blank line after the final
paragraph and indicate which issue is fixed in the specific format
below.

Fix #42
```

Write the summary in the imperative, without a prefix such as `fix:`.

## Pull requests

1. Fork the repository and create a branch from `main`, with a name that says what it is for, such as `issue-42`.
2. Open the pull request against `main`. Say which issue it addresses and how you tested it.
3. Every check has to pass before the merge.

Until your first pull request is merged, you can have one open at a time. Drafts count.

If a maintainer asks for a change and gets no answer for 30 days, the pull request may be closed. You can pick it up again whenever you like.

A pull request is merged as a single squashed commit, and its title becomes the summary of that commit.

## Branches and versions

- `main` has the next version. A `release/<major>.<minor>` branch, such as `release/0.1`, is created only when a version already published needs a fix and `main` has moved on to the next one. The fix goes to `main` first.
- Versions follow [Semantic Versioning](https://semver.org), and the major version doesn't follow the one of .NET, because one version of the package supports more than one version of .NET.
- **Patch:** fixes. The public API, the message format and the channels stay compatible.
- **Minor:** new features and support for new versions of .NET, Npgsql or PostgreSQL. While the major version is 0, also anything that breaks compatibility or drops a version, with a warning in the release notes.
- **Major:** from 1.0.0 on, anything that breaks compatibility or drops a version. 1.0.0 comes when the public API and the message format are considered stable.
- A tag such as `v0.1.0` tests that version and stages it on nuget.org, where a maintainer releases it. Only maintainers create tags.

## Language

English is the project's language. Please write code, comments, error and log messages, documentation, commit messages, issues and pull requests in English.
