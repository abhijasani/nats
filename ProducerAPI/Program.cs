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

// Publish batch messages for load testing - fire and forget for max throughput
app.MapPost("/api/publish-batch", async (int count, NatsConnection nats) =>
{
    try
    {
        for (int i = 0; i < count; i++)
        {
            // Generate ~1KB content with meaningful text
            var baseText = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non proident, sunt in culpa qui officia deserunt mollit anim id est laborum. ";
            var padding = string.Concat(Enumerable.Repeat(baseText, 2)); // ~1KB of text
            var message = new Message
            {
                Id = Guid.NewGuid().ToString(),
                Content = $"Batch message {i + 1} - {padding}",
                // Content = $"Batch message {i + 1}",
                Timestamp = DateTime.UtcNow
            };

            var payload = JsonSerializer.SerializeToUtf8Bytes(message);

            // Fire and forget - don't await for max throughput
            _ = nats.PublishAsync("orders.created", payload);
        }

        return Results.Ok(new
        {
            Success = true,
            Count = count,
            Message = $"{count} messages queued successfully"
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

