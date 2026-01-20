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
        _logger.LogInformation("NATS Consumer started with Request-Reply and Pub-Sub patterns");

        // Start both subscription tasks
        var requestReplyTask = HandleRequestReplyAsync(stoppingToken);
        var batchTask = HandleBatchMessagesAsync(stoppingToken);

        await Task.WhenAll(requestReplyTask, batchTask);
    }

    private async Task HandleRequestReplyAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Starting Request-Reply subscription on 'orders.request'");

        // Subscribe to request-reply subject
        await foreach (var msg in _nats.SubscribeAsync<byte[]>("orders.request", cancellationToken: stoppingToken))
        {
            try
            {
                var message = JsonSerializer.Deserialize<Message>(msg.Data)!;

                var receivedAt = DateTime.UtcNow;
                var latency = (receivedAt - message.Timestamp).TotalMilliseconds;

                var receivedMessage = new ReceivedMessage
                {
                    MessageId = message.Id,
                    Content = message.Content,
                    OriginalTimestamp = message.Timestamp,
                    ReceivedAt = receivedAt,
                    LatencyMs = latency
                };

                _messages.Add(receivedMessage);

                // Reply with the received message
                var replyPayload = JsonSerializer.SerializeToUtf8Bytes(receivedMessage);
                await msg.ReplyAsync(replyPayload, cancellationToken: stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing request-reply message");
            }
        }
    }

    private async Task HandleBatchMessagesAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Starting Request-Reply subscription on 'orders.batch'");

        // Subscribe to batch subject with request-reply pattern
        await foreach (var msg in _nats.SubscribeAsync<byte[]>("orders.batch", cancellationToken: stoppingToken))
        {
            try
            {
                // Log the received message size
                var receivedSizeBytes = msg.Data?.Length ?? 0;
                var receivedSizeMB = receivedSizeBytes / (1024.0 * 1024.0);
                Console.WriteLine($"Consumer received message with size: {receivedSizeMB:F2} MB ({receivedSizeBytes} bytes)");
                _logger.LogInformation("Consumer received message with size: {SizeMB:F2} MB ({SizeBytes} bytes)", receivedSizeMB, receivedSizeBytes);

                var message = JsonSerializer.Deserialize<Message>(msg.Data)!;

                var receivedAt = DateTime.UtcNow;
                var latency = (receivedAt - message.Timestamp).TotalMilliseconds;

                var receivedMessage = new ReceivedMessage
                {
                    MessageId = message.Id,
                    Content = message.Content,
                    OriginalTimestamp = message.Timestamp,
                    ReceivedAt = receivedAt,
                    LatencyMs = latency
                };

                _messages.Add(receivedMessage);

                // Create 8 MB response payload
                var replyPayload = CreateLargeReplyPayload(receivedMessage, targetSizeInMB: 8);
                Console.WriteLine($"Consumer sending reply with size: {replyPayload.Length / (1024.0 * 1024.0):F2} MB ({replyPayload.Length} bytes)");
                await msg.ReplyAsync(replyPayload, cancellationToken: stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing batch message");
            }
        }
    }

    /// <summary>
    /// Creates a large payload of approximately the specified size in MB
    /// </summary>
    private byte[] CreateLargeReplyPayload(ReceivedMessage originalMessage, int targetSizeInMB)
    {
        const int bytesPerMB = 1024 * 1024;
        int targetBytes = targetSizeInMB * bytesPerMB;

        // Create a response object with padding data to reach target size
        var largeResponse = new
        {
            originalMessage.MessageId,
            originalMessage.Content,
            originalMessage.OriginalTimestamp,
            originalMessage.ReceivedAt,
            originalMessage.LatencyMs,
            // Add padding to reach target size
            Padding = new string('X', targetBytes - 500) // Reserve ~500 bytes for JSON overhead
        };

        var payload = JsonSerializer.SerializeToUtf8Bytes(largeResponse);

        _logger.LogInformation("Created reply payload of {Size:F2} MB", payload.Length / (double)bytesPerMB);

        return payload;
    }

}