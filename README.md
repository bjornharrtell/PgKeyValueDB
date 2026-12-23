# PgKeyValueDB

![NuGet Version](https://img.shields.io/nuget/v/PgKeyValueDB)
[![Coverage Status](https://coveralls.io/repos/github/bjornharrtell/PgKeyValueDB/badge.svg?branch=main)](https://coveralls.io/github/bjornharrtell/PgKeyValueDB?branch=main)

## Introduction

A simple as possible document database abstraction and implementation using PostgreSQL.

It uses [POCO mapping](https://www.npgsql.org/doc/types/json.html#poco-mapping) to
allow use of any C# instance that can be (de)serialized from/to a JSON object as a value.

## Usage

It's recommended to use [.NET Dependency Injection](https://www.nuget.org/packages/Npgsql.DependencyInjection#readme-body-tab)
and setup via your Startup class like this:

```csharp
services.AddPgKeyValueDB(connectionString);
```

You can then inject `PgKeyValueDB` as constructor parameter where you need it.

The `PgKeyValueDB` instance offers basic API to do `Create`, `Update`, `Upsert`, `Get`, `Exists`, and `Remove` operations (and async variants) with optional partition key and expiration.

Additional API a `GetListAsync`, `Count` and `RemoveAll` with Linq expression filtering support. For large partitions it's recommended to create manual indexes for specific expressions.

### Custom SQL

Use `db.DataSource` to run custom commands on the same connection pool. Dispose your commands and connections, and leave disposal of the shared data source to its owner.

`db.SchemaName` and `db.TableName` expose the configured names, including the service key suffix on keyed tables. `db.TableRef` combines them as `schema.table` without adding quotes. Use trusted configuration for these identifiers and parameterise query values.

### Counting across partitions

`Count()` counts entries in the default partition. Use `Count(pid)` for one partition, `CountInPartitions(pids)` for a selection or `CountGlobal()` for all partitions. All three exclude expired entries and support LINQ filters and async calls.

```csharp
var selected = await db.CountInPartitionsAsync<User>(["east", "west"], user => user.Status == "active");
var total = await db.CountGlobalAsync<User>(user => user.Status == "active");
```

An empty selection returns zero. Repeating a partition ID does not increase the count.

### Filtering by a local list of strings

Use a captured list or array to match a string property against several values.

```csharp
string[] names = ["Alice", "Bob"];
var count = await db.CountAsync<User>("east", user => names.Any(name => name == user.Name));
```

The filter uses one PostgreSQL array parameter. An empty list matches nothing. Equality is case-sensitive and uses `COLLATE "C"`. Use the same collation on an expression index for this comparison.

## FAQ

### Running tests

Requires Docker. Run the full test suite self-contained:

```sh
docker compose --profile test up --abort-on-container-exit --exit-code-from test
```

### What about distributed/concurrent usage?

Should be no different from standard PostgreSQL behaviour i.e https://www.postgresql.org/docs/current/transaction-iso.html.
Note that default isolation level can be set in connection string with fx `Options=-c default_transaction_isolation=serializable`.
