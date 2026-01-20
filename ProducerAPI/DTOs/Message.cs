namespace consumer.Dtos;

public record MessageRequest(string Content);

public record Message
{
    public string Id { get; set; } = string.Empty;
    public string Content { get; set; } = string.Empty;
    public DateTime Timestamp { get; set; }
}

public record ReceivedMessage
{
    public string MessageId { get; set; } = string.Empty;
    public string Content { get; set; } = string.Empty;
    public DateTime OriginalTimestamp { get; set; }
    public DateTime ReceivedAt { get; set; }
    public double LatencyMs { get; set; }
}