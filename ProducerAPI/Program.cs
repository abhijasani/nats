using NATS.Client.Core;
using System.Text.Json;
using consumer.Dtos;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

// Register NATS connection as singleton
builder.Services.AddSingleton(sp =>
{
    var configuration = sp.GetRequiredService<IConfiguration>();
    // Check environment variable first (for Docker), then config, then default
    var natsUrl = Environment.GetEnvironmentVariable("NATS_URL");
    if (string.IsNullOrEmpty(natsUrl))
    {
        natsUrl = configuration["NatsUrl"];
    }
    if (string.IsNullOrEmpty(natsUrl))
    {
        natsUrl = "nats://localhost:4222";
    }
    Console.WriteLine($"Connecting to NATS at: {natsUrl}");
    var opts = NatsOpts.Default with { Url = natsUrl };
    return new NatsConnection(opts);
});

var app = builder.Build();

var nats = app.Services.GetRequiredService<NatsConnection>();


// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapPost("/api/publish", async (MessageRequest request, NatsConnection nats) =>
{
    try
    {
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Content = request.Content,
            Timestamp = DateTime.UtcNow
        };

        var payload = JsonSerializer.SerializeToUtf8Bytes(message);

        // Request-Reply pattern: send request and wait for reply
        var reply = await nats.RequestAsync<byte[], byte[]>("orders.request", payload);

        // Deserialize the reply
        var replyData = JsonSerializer.Deserialize<ReceivedMessage>(reply.Data);

        return Results.Ok(new
        {
            Success = true,
            MessageId = message.Id,
            Message = "Message processed successfully",
            Reply = replyData
        });
    }
    catch (Exception ex)
    {
        return Results.Problem($"Error publishing message: {ex.Message}");
    }
});

app.MapPost("/api/publish-batch", async (int count, NatsConnection nats) =>
{
    try
    {
        var replies = new List<object>();
        for (int i = 0; i < count; i++)
        {
            // Generate ~8.5 MB content
            const int bytesPerMB = 1024 * 1024;
            const int bytesPerKB = 1024;
            int targetBytes = (8 * bytesPerMB) + (512 * bytesPerKB); // 8.5 MB

            var padding = new string('X', targetBytes - 200); // Reserve ~200 bytes for JSON overhead
            var message = new Message
            {
                Id = Guid.NewGuid().ToString(),
                Content = $"Batch message {i + 1} - {padding}",
                Timestamp = DateTime.UtcNow
            };

            var payload = JsonSerializer.SerializeToUtf8Bytes(message);

            // Log the message size being sent
            Console.WriteLine($"Sending message {i + 1} with size: {payload.Length / (double)bytesPerMB:F2} MB ({payload.Length} bytes)");

            // Request-Reply pattern for batch - wait for reply
            var reply = await nats.RequestAsync<byte[], byte[]>("orders.batch", payload);
            // Get reply size in bytes
            var replySizeBytes = reply.Data?.Length ?? 0;
            var replySizeKB = replySizeBytes / 1024.0;
            var replySizeMB = replySizeKB / 1024.0;

            // Log the reply size from consumer
            Console.WriteLine($"Received reply from consumer with size: {replySizeMB:F2} MB ({replySizeBytes} bytes)");

            // Deserialize the reply to see the data
            var replyData = JsonSerializer.Deserialize<JsonElement>(reply.Data ?? Array.Empty<byte>());
            Console.WriteLine(replyData);

            replies.Add(new
            {
                MessageIndex = i + 1,
                ReplySizeBytes = replySizeBytes,
                ReplySizeKB = Math.Round(replySizeKB, 2),
                ReplySizeMB = Math.Round(replySizeMB, 2),
                // Show first 500 chars of the reply as string to verify
                ReplyPreview = reply.Data != null ? System.Text.Encoding.UTF8.GetString(reply.Data).Substring(0, Math.Min(500, reply.Data.Length)) : "",
                // Show the actual fields (without the large padding)
                MessageId = replyData.TryGetProperty("MessageId", out var msgId) ? msgId.GetString() : null,
                LatencyMs = replyData.TryGetProperty("LatencyMs", out var latency) ? latency.GetDouble() : 0,
                HasPadding = replyData.TryGetProperty("Padding", out _)
            });
        }

        return Results.Ok(new
        {
            Success = true,
            Count = count,
            Message = $"{count} messages processed with 8.5 MB messages",
            Replies = replies
        });
    }
    catch (Exception ex)
    {
        return Results.Problem($"Error publishing batch: {ex.Message}");
    }
});

// Health check
app.MapGet("/health", () => Results.Ok(new { Status = "Healthy", Service = "Producer API" }));

app.UseHttpsRedirection();

app.Run();

