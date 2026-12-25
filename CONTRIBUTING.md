# Contributing

Run the tests with the .NET 11 SDK and the .NET 10 runtime installed:

```bash
dotnet test -p:NpgsqlVersion=10.0.4
dotnet test -p:NpgsqlVersion=11.0.0
```

The integration tests start PostgreSQL in a container, so Docker must be running. Set `POSTGRES_VERSION` to choose the version; the default is 19.0.

## Language

English is the project's language. Please write code, comments, error and log messages, documentation, commit messages, issues and pull requests in English.
