using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using UserEventProcessor.Models;

namespace UserEventProcessor.Services;

public class KafkaConsumer
{
    private readonly string _bootstrapServers;
    private readonly string _groupId;
    private readonly string _topic;
    private readonly EventObservable _observable;

    public KafkaConsumer(string bootstrapServers, string groupId, string topic, EventObservable observable)
    {
        _bootstrapServers = bootstrapServers;
        _groupId = groupId;
        _topic = topic;
        _observable = observable;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        return Task.Run(() => RunLoop(cancellationToken), cancellationToken);
    }

    private void RunLoop(CancellationToken cancellationToken)
    {
        var conf = new ConsumerConfig
        {
            BootstrapServers = _bootstrapServers,
            GroupId = _groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(conf).Build();
        consumer.Subscribe(_topic);

        Console.WriteLine($"Kafka consumer subscribed to topic {_topic}");

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var cr = consumer.Consume(cancellationToken);
                    if (cr == null) continue;

                    var msg = cr.Message.Value;
                    if (string.IsNullOrWhiteSpace(msg)) continue;

                    try
                    {
                        var evt = JsonSerializer.Deserialize<UserEvent>(msg, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
                        if (evt != null)
                        {
                            _observable.Publish(evt);
                        }
                    }
                    catch (JsonException jex)
                    {
                        Console.WriteLine($"JSON parse error: {jex.Message}");
                    }
                }
                catch (ConsumeException cex)
                {
                    Console.WriteLine($"Consume error: {cex.Error.Reason}");
                }
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Kafka consumer loop cancelled.");
        }
        finally
        {
            try { consumer.Close(); } catch { }
        }
    }
}
