using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Data.SqlClient;

var bootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:29092";
var topic = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? "cdc-demo.cdc_demo.Sales.Customers";
var groupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "scd-consumer";
var sqlServerConnectionString =
    Environment.GetEnvironmentVariable("SCD_SQLSERVER_CONNECTION_STRING") ??
    "Server=localhost,1433;Database=warehouse;User Id=sa;Password=Change_this_password_123!;Encrypt=False;TrustServerCertificate=True";

await using var dimension = new ScdDimensionStore(sqlServerConnectionString);
await dimension.InitializeAsync();

var config = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = groupId,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    AllowAutoCreateTopics = false
};

using var consumer = new ConsumerBuilder<string, string?>(config)
    .SetErrorHandler((_, error) => Console.Error.WriteLine($"Kafka error: {error.Reason}"))
    .Build();

consumer.Subscribe(topic);
Console.WriteLine($"Listening to {topic} on {bootstrapServers}");
Console.WriteLine("Writing SCD Type 2 dimension to warehouse.dim.DimCustomer in SQL Server");

Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    consumer.Close();
    Environment.Exit(0);
};

while (true)
{
    try
    {
        var result = consumer.Consume(TimeSpan.FromSeconds(1));
        if (result?.Message?.Value is null)
        {
            continue;
        }

        var change = CustomerChange.FromDebeziumJson(result.Message.Value);
        if (change is null)
        {
            consumer.Commit(result);
            continue;
        }

        await dimension.ApplyAsync(change);
        consumer.Commit(result);

        Console.WriteLine($"{change.Operation,-6} customer {change.CustomerId} at {change.EventTime:O}");
    }
    catch (ConsumeException ex)
    {
        Console.Error.WriteLine($"Consume failed: {ex.Error.Reason}");
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine(ex);
    }
}

internal sealed record CustomerChange(
    string Operation,
    int CustomerId,
    string? CustomerCode,
    string? FullName,
    string? Email,
    string? City,
    string? LoyaltyTier,
    DateTimeOffset EventTime)
{
    public static CustomerChange? FromDebeziumJson(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var payload = doc.RootElement.TryGetProperty("payload", out var wrappedPayload)
            ? wrappedPayload
            : doc.RootElement;

        if (payload.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        var operation = payload.GetProperty("op").GetString() ?? "";
        if (operation is not ("c" or "r" or "u" or "d"))
        {
            return null;
        }

        var rowElement = operation == "d" ? payload.GetProperty("before") : payload.GetProperty("after");
        if (rowElement.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            return null;
        }

        return new CustomerChange(
            Operation: operation switch
            {
                "r" => "snapshot",
                "c" => "insert",
                "u" => "update",
                "d" => "delete",
                _ => operation
            },
            CustomerId: rowElement.GetProperty("CustomerId").GetInt32(),
            CustomerCode: ReadString(rowElement, "CustomerCode"),
            FullName: ReadString(rowElement, "FullName"),
            Email: ReadString(rowElement, "Email"),
            City: ReadString(rowElement, "City"),
            LoyaltyTier: ReadString(rowElement, "LoyaltyTier"),
            EventTime: ReadEventTime(payload));
    }

    private static string? ReadString(JsonElement element, string propertyName) =>
        element.TryGetProperty(propertyName, out var property) && property.ValueKind != JsonValueKind.Null
            ? property.GetString()
            : null;

    private static DateTimeOffset ReadEventTime(JsonElement payload)
    {
        if (payload.TryGetProperty("ts_ms", out var tsMs) && tsMs.TryGetInt64(out var epochMs))
        {
            return DateTimeOffset.FromUnixTimeMilliseconds(epochMs);
        }

        return DateTimeOffset.UtcNow;
    }
}

internal sealed class ScdDimensionStore : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SqlConnection _connection;

    public ScdDimensionStore(string connectionString)
    {
        _connectionString = connectionString;
        _connection = new SqlConnection(connectionString);
    }

    public async Task InitializeAsync()
    {
        await EnsureDatabaseExistsAsync();
        await _connection.OpenAsync();

        var command = _connection.CreateCommand();
        command.CommandText =
            """
            IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'dim')
            BEGIN
                EXEC(N'CREATE SCHEMA dim');
            END;

            IF OBJECT_ID(N'dim.DimCustomer', N'U') IS NULL
            BEGIN
                CREATE TABLE dim.DimCustomer
                (
                    CustomerKey BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimCustomer PRIMARY KEY,
                    CustomerId INT NOT NULL,
                    CustomerCode NVARCHAR(32) NULL,
                    FullName NVARCHAR(200) NULL,
                    Email NVARCHAR(320) NULL,
                    City NVARCHAR(100) NULL,
                    LoyaltyTier NVARCHAR(40) NULL,
                    ValidFrom DATETIMEOFFSET(3) NOT NULL,
                    ValidTo DATETIMEOFFSET(3) NULL,
                    IsCurrent BIT NOT NULL,
                    SourceOperation NVARCHAR(20) NOT NULL,
                    SourceEventTime DATETIMEOFFSET(3) NOT NULL
                );
            END;

            IF NOT EXISTS
            (
                SELECT 1
                FROM sys.indexes
                WHERE name = N'IX_DimCustomer_Current'
                  AND object_id = OBJECT_ID(N'dim.DimCustomer')
            )
            BEGIN
                CREATE INDEX IX_DimCustomer_Current
                    ON dim.DimCustomer (CustomerId, IsCurrent);
            END;
            """;

        await command.ExecuteNonQueryAsync();
    }

    private async Task EnsureDatabaseExistsAsync()
    {
        var builder = new SqlConnectionStringBuilder(_connectionString);
        var databaseName = builder.InitialCatalog;
        if (string.IsNullOrWhiteSpace(databaseName))
        {
            databaseName = "warehouse";
            builder.InitialCatalog = databaseName;
        }

        var masterBuilder = new SqlConnectionStringBuilder(builder.ConnectionString)
        {
            InitialCatalog = "master"
        };

        await using var master = new SqlConnection(masterBuilder.ConnectionString);
        await master.OpenAsync();

        var command = master.CreateCommand();
        command.CommandText =
            """
            IF DB_ID(@databaseName) IS NULL
            BEGIN
                DECLARE @sql NVARCHAR(MAX) = N'CREATE DATABASE ' + QUOTENAME(@databaseName);
                EXEC sys.sp_executesql @sql;
            END;
            """;
        command.Parameters.AddWithValue("@databaseName", databaseName);
        await command.ExecuteNonQueryAsync();
    }

    public async Task ApplyAsync(CustomerChange change)
    {
        await using var transaction = _connection.BeginTransaction();
        var current = await GetCurrentAsync(change.CustomerId, transaction);

        if (change.Operation == "delete")
        {
            if (current is not null)
            {
                await ExpireCurrentAsync(current.CustomerKey, change.EventTime, transaction);
            }

            await transaction.CommitAsync();
            return;
        }

        if (current is not null && current.HasSameAttributes(change))
        {
            await transaction.CommitAsync();
            return;
        }

        if (current is not null)
        {
            await ExpireCurrentAsync(current.CustomerKey, change.EventTime, transaction);
        }

        await InsertVersionAsync(change, transaction);
        await transaction.CommitAsync();
    }

    private async Task<DimCustomer?> GetCurrentAsync(int customerId, SqlTransaction transaction)
    {
        var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            SELECT CustomerKey, CustomerId, CustomerCode, FullName, Email, City, LoyaltyTier
            FROM dim.DimCustomer
            WHERE CustomerId = @customerId AND IsCurrent = 1;
            """;
        command.Parameters.AddWithValue("@customerId", customerId);

        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return null;
        }

        return new DimCustomer(
            CustomerKey: reader.GetInt64(0),
            CustomerId: reader.GetInt32(1),
            CustomerCode: reader.IsDBNull(2) ? null : reader.GetString(2),
            FullName: reader.IsDBNull(3) ? null : reader.GetString(3),
            Email: reader.IsDBNull(4) ? null : reader.GetString(4),
            City: reader.IsDBNull(5) ? null : reader.GetString(5),
            LoyaltyTier: reader.IsDBNull(6) ? null : reader.GetString(6));
    }

    private async Task ExpireCurrentAsync(long customerKey, DateTimeOffset validTo, SqlTransaction transaction)
    {
        var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            UPDATE dim.DimCustomer
            SET ValidTo = @validTo,
                IsCurrent = 0
            WHERE CustomerKey = @customerKey;
            """;
        command.Parameters.AddWithValue("@validTo", validTo);
        command.Parameters.AddWithValue("@customerKey", customerKey);

        await command.ExecuteNonQueryAsync();
    }

    private async Task InsertVersionAsync(CustomerChange change, SqlTransaction transaction)
    {
        var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            INSERT INTO dim.DimCustomer
            (
                CustomerId,
                CustomerCode,
                FullName,
                Email,
                City,
                LoyaltyTier,
                ValidFrom,
                ValidTo,
                IsCurrent,
                SourceOperation,
                SourceEventTime
            )
            VALUES
            (
                @customerId,
                @customerCode,
                @fullName,
                @email,
                @city,
                @loyaltyTier,
                @validFrom,
                NULL,
                1,
                @sourceOperation,
                @sourceEventTime
            );
            """;
        command.Parameters.AddWithValue("@customerId", change.CustomerId);
        command.Parameters.AddWithValue("@customerCode", (object?)change.CustomerCode ?? DBNull.Value);
        command.Parameters.AddWithValue("@fullName", (object?)change.FullName ?? DBNull.Value);
        command.Parameters.AddWithValue("@email", (object?)change.Email ?? DBNull.Value);
        command.Parameters.AddWithValue("@city", (object?)change.City ?? DBNull.Value);
        command.Parameters.AddWithValue("@loyaltyTier", (object?)change.LoyaltyTier ?? DBNull.Value);
        command.Parameters.AddWithValue("@validFrom", change.EventTime);
        command.Parameters.AddWithValue("@sourceOperation", change.Operation);
        command.Parameters.AddWithValue("@sourceEventTime", change.EventTime);

        await command.ExecuteNonQueryAsync();
    }

    public async ValueTask DisposeAsync() => await _connection.DisposeAsync();
}

internal sealed record DimCustomer(
    long CustomerKey,
    int CustomerId,
    string? CustomerCode,
    string? FullName,
    string? Email,
    string? City,
    string? LoyaltyTier)
{
    public bool HasSameAttributes(CustomerChange change) =>
        CustomerCode == change.CustomerCode &&
        FullName == change.FullName &&
        Email == change.Email &&
        City == change.City &&
        LoyaltyTier == change.LoyaltyTier;
}
