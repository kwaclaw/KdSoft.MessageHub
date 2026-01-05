using System.Net.Http.Json;
using System.Net.ServerSentEvents;
using System.Text.Json;
using KdSoft.MessageHub.Shared;

var jsonOptions = new JsonSerializerOptions {
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
};

CancellationTokenSource cts = new CancellationTokenSource();
Console.CancelKeyPress += (sender, eventArgs) => {
    cts.Cancel();
    eventArgs.Cancel = true;
};

Message<string>? ParseEvent(string eventType, ReadOnlySpan<byte> bytes) {
    try {
        if (eventType.StartsWith("##"))
            return new Message<string> { Payload = $"{eventType}: {System.Text.Encoding.UTF8.GetString(bytes)}" };
        var msg = JsonSerializer.Deserialize<Message<string>>(bytes, jsonOptions);
        return msg;
    }
    catch (JsonException) {
        return new Message<string> { Payload = $"<invalid JSON: {System.Text.Encoding.UTF8.GetString(bytes)}>" };
    }
}

async Task ReadEvents(Stream stream) {
    await foreach (SseItem<Message<string>?> item in SseParser.Create(stream, ParseEvent).EnumerateAsync(cts.Token)) {
        Console.WriteLine(item.Data?.Payload ?? "<none>");
    }
}

Console.WriteLine("Started");

using HttpClient client = new();
using Stream stream = await client.GetStreamAsync("https://localhost:7000/message/subscribe/topic1/topic2?subscriberId=123", cts.Token);
var eventTask = ReadEvents(stream);

while (!cts.IsCancellationRequested) {
    string? line = Console.ReadLine();
    if (line == null || line.Equals("exit", StringComparison.OrdinalIgnoreCase))
        break;

    try {
        var message = new Message<string> { Payload = line };
        using HttpRequestMessage request = new(HttpMethod.Post, "https://localhost:7000/message/post/topic1/topic2") {
            Content = JsonContent.Create(message)
        };
        using HttpResponseMessage response = await client.SendAsync(request, cts.Token);
        response.EnsureSuccessStatusCode();
    }
    catch (Exception ex) {
        Console.WriteLine(ex);
    }
}

try {
    await eventTask.ConfigureAwait(false);
}
catch (OperationCanceledException) {
    // ignore
}

