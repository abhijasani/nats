using NATS.Client.Core;
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using consumer.Dtos;
using System.Text.Json;

namespace Consumer.Service;

public class NatsConsumerService : BackgroundService
{
    private readonly NatsConnection _nats;
    private readonly ConcurrentBag<ReceivedMessage> _messages;
    private readonly ILogger<NatsConsumerService> _logger;

    public NatsConsumerService(
        NatsConnection nats,
        ConcurrentBag<ReceivedMessage> messages,
        ILogger<NatsConsumerService> logger)
    {
        _nats = nats;
        _messages = messages;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("NATS Consumer started");

        // Subscribe to the subject for at-least-once delivery
        await foreach (var msg in _nats.SubscribeAsync<byte[]>("orders.created", cancellationToken: stoppingToken))
        {
            try
            {
                // Log the raw payload for debugging
                var rawJson = System.Text.Encoding.UTF8.GetString(msg.Data)!;
                // _logger.LogInformation("Raw message payload: {RawJson}", rawJson);

                var message = JsonSerializer.Deserialize<Message>(msg.Data)!;

                var receivedAt = DateTime.UtcNow;
                var latency = (receivedAt - message.Timestamp).TotalMilliseconds;

                _messages.Add(new ReceivedMessage
                {
                    MessageId = message.Id,
                    Content = message.Content,
                    OriginalTimestamp = message.Timestamp,
                    ReceivedAt = receivedAt,
                    LatencyMs = latency
                });

                // _logger.LogInformation("Received {MessageId}", message.Id);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing message");
            }
        }
    }

}