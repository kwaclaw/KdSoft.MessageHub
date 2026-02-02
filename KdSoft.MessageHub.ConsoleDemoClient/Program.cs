using System.Net.Http.Json;
using System.Net.ServerSentEvents;
using System.Text;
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

//string? subscriberId = null;
//string? timeoutMs = null;

Message<string>? ParseEvent(string eventType, ReadOnlySpan<byte> bytes) {
    try {
        switch (eventType) {
            case "##keepAlive":
                return null;
            case "##close":
                cts.Cancel();
                return null;
            case "##setSubscriberId":
                var eventData = Encoding.UTF8.GetString(bytes);
                var msg = eventData?.Split('\n') switch {
                    [var subscriberId] => new Message<string> { Payload = $"Subscriber Id: {subscriberId}" },
                    [var subscriberId, var timeoutMs] => new Message<string> { Payload = $"Subscriber Id: {subscriberId}\nTimeout: {timeoutMs}" },
                    _ => new Message<string> { Payload = "" }
                };
                return msg;
            case "ski":
                var skiMsg = JsonSerializer.Deserialize<Message<string>>(bytes, jsonOptions);
                skiMsg?.Payload = "Received ski event: " + skiMsg.Payload;
                return skiMsg;
            default:
                return JsonSerializer.Deserialize<Message<string>>(bytes, jsonOptions);
        }
    }
    catch (JsonException) {
        return new Message<string> { Payload = $"<invalid JSON: {Encoding.UTF8.GetString(bytes)}>" };
    }
}

async Task ReadEvents(Stream stream) {
    await foreach (SseItem<Message<string>?> item in SseParser.Create(stream, ParseEvent).EnumerateAsync(cts.Token)) {
        Console.WriteLine(item.Data?.Payload ?? "<none>");
    }
}

var baseUri = new Uri("https://localhost:7000/message/");

Console.WriteLine("Started");

using HttpClient client = new();

using HttpRequestMessage sseRequest = new(HttpMethod.Get, new Uri(baseUri, "subscribe/sports/winter"));
sseRequest.Headers.Accept.ParseAdd("text/event-stream");
using var response = await client.SendAsync(sseRequest, HttpCompletionOption.ResponseHeadersRead, cts.Token);

using var stream = await response.Content.ReadAsStreamAsync();
var eventTask = ReadEvents(stream);

while (!cts.IsCancellationRequested) {
    string? line = Console.ReadLine();
    if (line == null || line.Equals("exit", StringComparison.OrdinalIgnoreCase))
        break;

    try {
        var message = new Message<string> { Payload = line };
        using var postResponse = await client.PostAsync(new Uri(baseUri, "send/sports/winter"), JsonContent.Create(message), cts.Token);
        postResponse.EnsureSuccessStatusCode();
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

