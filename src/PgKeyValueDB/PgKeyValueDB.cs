using System.Linq.Expressions;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using Ctx = Wololo.PgKeyValueDB.NpgsqlDataSourceExtensions.NpgsqlCommandContext;

namespace Wololo.PgKeyValueDB;

public class PgKeyValueDB
{
    private readonly NpgsqlDataSource dataSource;
    private readonly string schemaName;
    private readonly string tableName;
    private readonly string tableRef;

    public NpgsqlDataSource DataSource => dataSource;
    public string SchemaName => schemaName;
    public string TableName => tableName;
    public string TableRef => tableRef;
    public JsonSerializerOptions JsonSerializerOptions { get; init; }
    const string DEFAULT_PID = "default";

    public PgKeyValueDB(NpgsqlDataSource dataSource, string schemaName, string tableName, JsonSerializerOptions jsonSerializerOptions)
    {
        this.dataSource = dataSource;
        this.schemaName = schemaName;
        this.tableName = tableName;
        tableRef = $"{schemaName}.{tableName}";
        JsonSerializerOptions = jsonSerializerOptions;
        Init();
    }

    private void Init()
    {
        dataSource.Execute(new Ctx($"create schema if not exists {schemaName}"));
        dataSource.Execute(new Ctx($@"create table if not exists {tableRef} (
    pid text check (char_length(id) between 1 and 255),
    id text check (char_length(id) between 1 and 255),
    value jsonb not null,
    created timestamptz not null,
    updated timestamptz,
    expires timestamptz,
    primary key (pid, id)
)", Prepare: false));
        dataSource.Execute(new Ctx($"create index if not exists idx_{schemaName}_{tableName}_created on {tableRef} (created)", Prepare: false));
        dataSource.Execute(new Ctx($"create index if not exists idx_{schemaName}_{tableName}_updated on {tableRef} (updated) where updated is not null", Prepare: false));
        dataSource.Execute(new Ctx($"create index if not exists idx_{schemaName}_{tableName}_expires on {tableRef} (expires) where expires is not null", Prepare: false));
    }

    static List<NpgsqlParameter> CreateParams(string pid, string? id = null)
    {
        var baseParams = new List<NpgsqlParameter> { new() { ParameterName = "pid", Value = pid } };
        if (id != null)
            baseParams.Add(new() { ParameterName = "id", Value = id });
        return baseParams;
    }

    static List<NpgsqlParameter> CreateParams<T>(string pid, string? id, T? value, DateTimeOffset? expires)
    {
        var baseParams = new List<NpgsqlParameter> { new() { ParameterName = "pid", Value = pid } };
        if (id != null)
            baseParams.Add(new() { ParameterName = "id", Value = id });
        if (value != null)
        {
            baseParams.Add(new() { ParameterName = "value", Value = value, NpgsqlDbType = NpgsqlDbType.Jsonb });
            baseParams.Add(new() { ParameterName = "expires", Value = (object?)expires ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.TimestampTz });
        }
        return baseParams;
    }

    string SelectSql => $"select value from {tableRef} where pid = @pid and id = @id and (expires is null or now() < expires)";
    string CreateCreateSql => $"insert into {tableRef} (pid, id, value, created, expires) values (@pid, @id, @value, now(), @expires)";
    string UpdateSql => $"update {tableRef} set value = @value, updated = now(), expires = @expires where pid = @pid and id = @id";
    string UpsertSql => $"insert into {tableRef} (pid, id, value, created, expires) values (@pid, @id, @value, now(), @expires) on conflict (pid, id) do update set value = @value, updated = now(), expires = @expires";
    string DeleteSql => $"delete from {tableRef} where pid = @pid and id = @id";
    string DeleteAllSql => $"delete from {tableRef} where pid = @pid";
    string DeleteAllExpiredSql => $"delete from {tableRef} where pid = @pid and now() >= expires";
    string DeleteAllExpiredGlobalSql => $"delete from {tableRef} where now() >= expires";
    string ExistsSql => $"select exists(select 1 from {tableRef} where pid = @pid and id = @id and (expires is null or now() < expires))";
    string CountGlobalSql => $"select count(1) from {tableRef} where (expires is null or now() < expires)";
    string CountSql => $"{CountGlobalSql} and pid = @pid";
    string CountInPartitionsSql => $"{CountGlobalSql} and pid = any(@pids)";

    public bool Create<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null) =>
        dataSource.Execute(new Ctx(CreateCreateSql, CreateParams(pid, id, value, expires))) > 0;
    public async Task<bool> CreateAsync<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(CreateCreateSql, CreateParams(pid, id, value, expires)), token) > 0;
    public bool Update<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null) =>
        dataSource.Execute(new Ctx(UpdateSql, CreateParams(pid, id, value, expires))) > 0;
    public async Task<bool> UpdateAsync<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(UpdateSql, CreateParams(pid, id, value, expires)), token) > 0;
    public bool Upsert<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null) =>
        dataSource.Execute(new Ctx(UpsertSql, CreateParams(pid, id, value, expires))) > 0;
    public async Task<bool> UpsertAsync<T>(string id, T value, string pid = DEFAULT_PID, DateTimeOffset? expires = null, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(UpsertSql, CreateParams(pid, id, value, expires)), token) > 0;
    public bool Remove(string id, string pid = DEFAULT_PID) =>
        dataSource.Execute(new Ctx(DeleteSql, CreateParams(pid, id))) > 0;
    public async Task<bool> RemoveAsync(string id, string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(DeleteSql, CreateParams(pid, id)), token) > 0;
    public int RemoveAll(string pid = DEFAULT_PID) =>
        dataSource.Execute(new Ctx(DeleteAllSql, CreateParams(pid)));
    public int RemoveAll<T>(string pid = DEFAULT_PID, Expression<Func<T, bool>>? where = null) =>
        dataSource.Execute(BuildCommandParams(DeleteAllSql, pid, where));
    public async Task<int> RemoveAllAsync(string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(DeleteAllSql, CreateParams(pid)), token);
    public async Task<int> RemoveAllAsync<T>(string pid = DEFAULT_PID, Expression<Func<T, bool>>? where = null, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(BuildCommandParams(DeleteAllSql, pid, where), token);
    public int RemoveAllExpired(string pid = DEFAULT_PID) =>
        dataSource.Execute(new Ctx(DeleteAllExpiredSql, CreateParams(pid)));
    public async Task<int> RemoveAllExpiredAsync(string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(DeleteAllExpiredSql, CreateParams(pid)), token);
    public int RemoveAllExpiredGlobal() =>
        dataSource.Execute(new Ctx(DeleteAllExpiredGlobalSql));
    public async Task<int> RemoveAllExpiredGlobalAsync(CancellationToken token = default) =>
        await dataSource.ExecuteAsync(new Ctx(DeleteAllExpiredGlobalSql), token);
    public T? Get<T>(string id, string pid = DEFAULT_PID) =>
        dataSource.Execute<T>(new Ctx(SelectSql, CreateParams(pid, id)));
    public async Task<T?> GetAsync<T>(string id, string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync<T>(new Ctx(SelectSql, CreateParams(pid, id)), token);
    public bool Exists(string id, string pid = DEFAULT_PID) =>
        dataSource.Execute<bool>(new Ctx(ExistsSql, CreateParams(pid, id)));
    public async Task<bool> ExistsAsync(string id, string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync<bool>(new Ctx(ExistsSql, CreateParams(pid, id)), token);
    public long Count(string pid = DEFAULT_PID) =>
        dataSource.Execute<long>(new Ctx(CountSql, CreateParams(pid)));
    public long Count<T>(string pid = DEFAULT_PID, Expression<Func<T, bool>>? where = null) =>
        dataSource.Execute<long>(BuildCommandParams(CountSql, pid, where));
    public async Task<long> CountAsync(string pid = DEFAULT_PID, CancellationToken token = default) =>
        await dataSource.ExecuteAsync<long>(new Ctx(CountSql, CreateParams(pid)), token);
    public async Task<long> CountAsync<T>(string pid = DEFAULT_PID, Expression<Func<T, bool>>? where = null, CancellationToken token = default) =>
        await dataSource.ExecuteAsync<long>(BuildCommandParams(CountSql, pid, where), token);

    public long CountInPartitions(IReadOnlyCollection<string> pids) =>
        CountInPartitions<object>(pids);
    public long CountInPartitions<T>(IReadOnlyCollection<string> pids, Expression<Func<T, bool>>? where = null) =>
        dataSource.Execute<long>(BuildPartitionCount(pids, where));
    public Task<long> CountInPartitionsAsync(IReadOnlyCollection<string> pids, CancellationToken token = default) =>
        CountInPartitionsAsync<object>(pids, token: token);
    public Task<long> CountInPartitionsAsync<T>(IReadOnlyCollection<string> pids, Expression<Func<T, bool>>? where = null, CancellationToken token = default) =>
        dataSource.ExecuteAsync<long>(BuildPartitionCount(pids, where), token);
    public long CountGlobal() =>
        dataSource.Execute<long>(new Ctx(CountGlobalSql));
    public long CountGlobal<T>(Expression<Func<T, bool>>? where = null) =>
        dataSource.Execute<long>(BuildCommandParams(CountGlobalSql, [], where));
    public Task<long> CountGlobalAsync(CancellationToken token = default) =>
        dataSource.ExecuteAsync<long>(new Ctx(CountGlobalSql), token);
    public Task<long> CountGlobalAsync<T>(Expression<Func<T, bool>>? where = null, CancellationToken token = default) =>
        dataSource.ExecuteAsync<long>(BuildCommandParams(CountGlobalSql, [], where), token);

    private Ctx BuildPartitionCount<T>(IReadOnlyCollection<string> pids, Expression<Func<T, bool>>? where)
    {
        ArgumentNullException.ThrowIfNull(pids);
        var ids = new NpgsqlParameter("pids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = pids as string[] ?? pids.ToArray() };
        // A generic prepared plan cannot account for the size of the partition list.
        return BuildCommandParams(CountInPartitionsSql, [ids], where, prepare: false);
    }

    private Ctx BuildCommandParams<T>(string sql, string pid, Expression<Func<T, bool>>? where) =>
        BuildCommandParams(sql, CreateParams(pid), where);

    private Ctx BuildCommandParams<T>(string sql, List<NpgsqlParameter> baseParams, Expression<Func<T, bool>>? where, bool prepare = true)
    {
        if (where != null)
        {
            var visitor = new SqlExpressionVisitor(JsonSerializerOptions);
            visitor.Visit(where);
            baseParams.AddRange(visitor.Parameters);
            sql = $"{sql} and {visitor.WhereClause}";
        }
        return new Ctx(sql, baseParams, prepare);
    }

    public IAsyncEnumerable<T> GetListAsync<T>(string pid = DEFAULT_PID, Expression<Func<T, bool>>? where = null, long? limit = null, long? offset = null, CancellationToken token = default)
    {
        var sql = $"select value from {tableRef} where pid = @pid and (expires is null or now() < expires)";
        var baseParams = new List<NpgsqlParameter>
        {
            new() { ParameterName = "pid", Value = pid },
            new() { ParameterName = "limit", Value = limit != null ? limit : DBNull.Value, NpgsqlDbType = NpgsqlDbType.Bigint },
            new() { ParameterName = "offset", Value = offset != null ? offset : DBNull.Value, NpgsqlDbType = NpgsqlDbType.Bigint }
        };
        if (where != null)
        {
            var visitor = new SqlExpressionVisitor(JsonSerializerOptions);
            visitor.Visit(where);
            baseParams.AddRange(visitor.Parameters);
            sql = $"{sql} and {visitor.WhereClause} limit @limit offset @offset";
        }
        else
        {
            sql += " limit @limit offset @offset";
        }
        return dataSource.ExecuteListAsync<T>(new Ctx(sql, baseParams), token);
    }
}