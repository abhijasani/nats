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

        // At-least-once delivery: publish to NATS
        await nats.PublishAsync("orders.created", payload);

        return Results.Ok(new
        {
            Success = true,
            MessageId = message.Id,
            Message = "Message published successfully"
        });
    }
    catch (Exception ex)
    {
        return Results.Problem($"Error publishing message: {ex.Message}");
    }
});

// Publish batch messages for load testing - 5 messages per second
app.MapPost("/api/publish-batch", async (int count, NatsConnection nats) =>
{
    try
    {
        const int messagesPerSecond = 5;
        int totalSent = 0;

        while (totalSent < count)
        {
            // Start timer for this batch
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            
            // Calculate how many messages to send in this batch (max 5, or remaining)
            int batchSize = Math.Min(messagesPerSecond, count - totalSent);

            Console.WriteLine($"Sending batch of {batchSize} messages (total sent so far: {totalSent})");

            for (int i = 0; i < batchSize; i++)
            {
                // Generate ~4 MB content
                const int bytesPerMB = 1024 * 1024;
                int targetBytes = 8 * bytesPerMB;

                var padding = new string('X', targetBytes - 200); // Reserve ~200 bytes for JSON overhead
                var message = new Message
                {
                    Id = Guid.NewGuid().ToString(),
                    Content = $"Batch message {totalSent + i + 1} - {padding}",
                    Timestamp = DateTime.UtcNow
                };

                var payload = JsonSerializer.SerializeToUtf8Bytes(message);

                // Log the message size being sent
                Console.WriteLine($"Sending message {totalSent + i + 1} with size: {payload.Length / (double)bytesPerMB:F2} MB ({payload.Length} bytes)");

                // Await publish to ensure message is sent
                await nats.PublishAsync("orders.created", payload);
            }

            totalSent += batchSize;

            // Wait for the remainder of 1 second (if there are more messages to send)
            if (totalSent < count)
            {
                var elapsed = stopwatch.ElapsedMilliseconds;
                var remainingDelay = 1000 - (int)elapsed;
                
                if (remainingDelay > 0)
                {
                    Console.WriteLine($"Waiting {remainingDelay}ms to complete 1 second... ({count - totalSent} messages remaining)");
                    await Task.Delay(remainingDelay);
                }
                else
                {
                    Console.WriteLine($"Batch took {elapsed}ms (longer than 1 second), continuing immediately... ({count - totalSent} messages remaining)");
                }
            }
        }

        return Results.Ok(new
        {
            Success = true,
            Count = count,
            Message = $"{count} messages sent successfully at {messagesPerSecond} messages per second"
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

