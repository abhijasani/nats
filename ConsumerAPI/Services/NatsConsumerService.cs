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
    private readonly string _consumerId;

    public NatsConsumerService(
        NatsConnection nats,
        ConcurrentBag<ReceivedMessage> messages,
        ILogger<NatsConsumerService> logger)
    {
        _nats = nats;
        _messages = messages;
        _logger = logger;
        _consumerId = Guid.NewGuid().ToString("N")[..8]; // Short unique ID for this consumer instance
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("NATS Consumer started with ID: {ConsumerId}", _consumerId);
        Console.WriteLine($"Consumer started with unique ID: {_consumerId}");

        // Subscribe to the subject - no queue group means each consumer gets ALL messages
        await foreach (var msg in _nats.SubscribeAsync<byte[]>("orders.created", cancellationToken: stoppingToken))
        {
            try
            {
                // Log the received message size with consumer ID
                var receivedSizeBytes = msg.Data?.Length ?? 0;
                var receivedSizeMB = receivedSizeBytes / (1024.0 * 1024.0);
                Console.WriteLine($"[Consumer {_consumerId}] Received message with size: {receivedSizeMB:F2} MB ({receivedSizeBytes} bytes)");

                var message = JsonSerializer.Deserialize<Message>(msg.Data)!;

                var receivedAt = DateTime.UtcNow;
                var latency = (receivedAt - message.Timestamp).TotalMilliseconds;

                _messages.Add(new ReceivedMessage
                {
                    MessageId = message.Id,
                    Content = receivedSizeMB.ToString(),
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