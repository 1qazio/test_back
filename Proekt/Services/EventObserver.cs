using System.Collections.Concurrent;
using System.Text.Json;
using UserEventProcessor.Models;

namespace UserEventProcessor.Services;

public class EventObserver : IObserver<UserEvent>, IDisposable
{
    private readonly DataStorage _storage;
    private readonly ConcurrentDictionary<string, int> _counts = new();
    private bool _completed = false;

    public EventObserver(DataStorage storage)
    {
        _storage = storage;
    }

    // Key format: "{userId}||{eventType}"
    private static string Key(int userId, string eventType) => $"{userId}||{eventType}";

    public void OnCompleted()
    {
        Console.WriteLine("Observer completed");
        _completed = true;
    }

    public void OnError(Exception error)
    {
        Console.WriteLine($"Observer error: {error.Message}");
    }

    public void OnNext(UserEvent value)
    {
        if (value == null) return;

        var key = Key(value.UserId, value.EventType);
        _counts.AddOrUpdate(key, 1, (_, old) => old + 1);

        // Persist incrementally — simple and safe for test task.
        var stat = new UserEventStat { UserId = value.UserId, EventType = value.EventType, Count = _counts[key] };
        try
        {
            _ = _storage.SaveStatAsync(stat);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Failed to save stat: {ex.Message}");
        }
    }

    public async Task FlushAsync()
    {
        // Persist full snapshot
        var snapshot = _counts.Select(kv =>
        {
            var parts = kv.Key.Split("||");
            return new UserEventStat { UserId = int.Parse(parts[0]), EventType = parts[1], Count = kv.Value };
        }).ToList();

        foreach (var s in snapshot)
        {
            try
            {
                await _storage.SaveStatAsync(s);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Flush save failed: {ex.Message}");
            }
        }
    }

    public void Dispose()
    {
        // Nothing for now
    }
}
