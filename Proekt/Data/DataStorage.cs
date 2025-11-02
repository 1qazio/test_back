using System.Text.Json;
using Npgsql;
using UserEventProcessor.Models;

namespace UserEventProcessor.Services;

public class DataStorage
{
    private readonly string? _pgConnString;
    private readonly string _jsonPath = Path.Combine(AppContext.BaseDirectory, "user_event_stats.json");
    private readonly object _fileLock = new();

    public DataStorage(string? postgresConnectionString)
    {
        _pgConnString = postgresConnectionString;
    }

    public async Task SaveStatAsync(UserEventStat stat)
    {
        if (_pgConnString is not null)
        {
            await SaveToPostgresAsync(stat);
        }
        else
        {
            await SaveToFileAsync(stat);
        }
    }

    private async Task SaveToPostgresAsync(UserEventStat stat)
    {
        await using var conn = new NpgsqlConnection(_pgConnString);
        await conn.OpenAsync();

        var sql = @"
INSERT INTO user_event_stats (user_id, event_type, count)
VALUES (@user_id, @event_type, @count)
ON CONFLICT (user_id, event_type) DO UPDATE
SET count = EXCLUDED.count;
";

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("@user_id", stat.UserId);
        cmd.Parameters.AddWithValue("@event_type", stat.EventType);
        cmd.Parameters.AddWithValue("@count", stat.Count);
        await cmd.ExecuteNonQueryAsync();
    }

    private Task SaveToFileAsync(UserEventStat stat)
    {
        lock (_fileLock)
        {
            List<UserEventStat> list;
            if (File.Exists(_jsonPath))
            {
                var txt = File.ReadAllText(_jsonPath);
                try
                {
                    list = JsonSerializer.Deserialize<List<UserEventStat>>(txt, new JsonSerializerOptions { PropertyNameCaseInsensitive = true }) ?? new List<UserEventStat>();
                }
                catch
                {
                    list = new List<UserEventStat>();
                }
            }
            else
            {
                list = new List<UserEventStat>();
            }

            var existing = list.FirstOrDefault(x => x.UserId == stat.UserId && string.Equals(x.EventType, stat.EventType, StringComparison.OrdinalIgnoreCase));
            if (existing != null)
            {
                existing.Count = stat.Count;
            }
            else
            {
                list.Add(stat);
            }

            var outJson = JsonSerializer.Serialize(list, new JsonSerializerOptions { WriteIndented = true });
            File.WriteAllText(_jsonPath, outJson);
        }

        return Task.CompletedTask;
    }
}
