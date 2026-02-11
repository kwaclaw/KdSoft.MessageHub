
/*
using System.Net.Http.Json;
using System.Net.ServerSentEvents;
using System.Text;
using System.Text.Json;
using KdSoft.MessageHub.Shared;
*/
///*
using KdSoft.MessageHub.Client;
using KdSoft.MessageHub.ConsoleDemoClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
//*/

///*
var hostBuilder = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) => {
        var op = context.Configuration.GetSection("HubClientOptions");
        services.Configure<HubClientOptions>(context.Configuration.GetSection("HubClientOptions"));
        services.AddHttpClient(DemoHubClient.DefaultHttpClientName);
        services.AddSingleton<DemoHubClientFactory>();
        services.AddHostedService<DemoClientService>();
    });

var host = hostBuilder.Build();

await host.RunAsync();
//*/

/*
string? subscriberId = null;
string? timeoutMs = null;
int messageId = 0;

CancellationTokenSource cts = new CancellationTokenSource();
Console.CancelKeyPress += (sender, eventArgs) => {
    cts.Cancel();
    eventArgs.Cancel = true;
};

var jsonOptions = new JsonSerializerOptions {
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
};

var baseUri = new Uri("https://localhost:7000/message/");
using HttpClient client = new();

Message<dynamic>? ParseEvent(string eventType, ReadOnlySpan<byte> bytes) {
    try {
        switch (eventType) {
            case "##keepAlive":
                return null;
            case "##close":
                cts.Cancel();
                return null;
            case "##setSubscriberId":
                var eventData = Encoding.UTF8.GetString(bytes);
                (subscriberId, timeoutMs) = eventData?.Split('\n') switch {
                    [var subId] => (subId, null),
                    [var subId, var toMs] => (subId, toMs),
                    _ => (null, null)
                };
                Console.WriteLine($"Subscriber Id: {subscriberId}\nTimeout: {timeoutMs}");
                return null;
            default:
                var defaultMsg = JsonSerializer.Deserialize<Message<dynamic>>(bytes, jsonOptions);
                if (defaultMsg is null) {
                    Console.WriteLine($"{eventType} event is empty");
                }
                return defaultMsg;
        }
    }
    catch (JsonException) {
        return new Message<dynamic> { Payload = $"<invalid JSON: {Encoding.UTF8.GetString(bytes)}>" };
    }
}

async Task ReadEvents(Stream stream) {
    await foreach (SseItem<Message<dynamic>?> item in SseParser.Create(stream, ParseEvent).EnumerateAsync(cts.Token)) {
        switch (item.EventType) {
            case "ski":
                var skiMsg = item.Data;
                if (skiMsg is null) {
                    Console.WriteLine("Ski event is empty");
                }
                else {
                    skiMsg.Payload = "Received ski event: " + skiMsg.Payload;
                }
                break;
            case "book":
                var bookMsg = item.Data;
                if (bookMsg is null) {
                    Console.WriteLine("Book event is empty");
                }
                else {
                    Console.WriteLine("Received book event: " + bookMsg.Payload);
                }
                if (!string.IsNullOrEmpty(bookMsg?.Correlation?.Id)) {
                    try {
                        var bookingNo = "461671";
                        var message = new Message<object> {
                            Correlation = new Correlation { Sender = subscriberId!, Id = bookMsg.Correlation.Id },
                            Payload = new { Kind = "Lift Ticket", No = bookingNo }
                        };
                        var receiver = bookMsg.Correlation.Sender;
                        var responseUri = new Uri(baseUri, $"send/sports/winter/book?subscriberId={receiver}");
                        using var postResponse = await client.PostAsync(responseUri, JsonContent.Create(message), cts.Token);
                        postResponse.EnsureSuccessStatusCode();
                    }
                    catch (Exception ex) {
                        Console.WriteLine(ex);
                    }
                }
                break;
            default:
                break;
        }
        Console.WriteLine(item.Data?.Payload ?? "<none>");
    }
}

Console.WriteLine("Started");

using HttpRequestMessage sseRequest = new(HttpMethod.Get, new Uri(baseUri, "subscribe/sports/winter"));
sseRequest.Headers.Accept.ParseAdd("text/event-stream");
using var response = await client.SendAsync(sseRequest, HttpCompletionOption.ResponseHeadersRead, cts.Token);
response.EnsureSuccessStatusCode();

using var stream = await response.Content.ReadAsStreamAsync();
var eventTask = ReadEvents(stream);

while (!cts.IsCancellationRequested) {
    string? line = Console.ReadLine();
    if (line == null || line.Equals("exit", StringComparison.OrdinalIgnoreCase))
        break;

    try {
        var message = new Message<string> {
            Correlation = new Correlation { Sender = subscriberId!, Id = $"{subscriberId}:{messageId++}" },
            Payload = line
        };
        //TODO wrap this in a helper class that manages correlation ids and response handling
        if (line.StartsWith("?")) {
            using var postResponse = await client.PostAsync(new Uri(baseUri, "send/sports/winter/question"), JsonContent.Create(message), cts.Token);
            postResponse.EnsureSuccessStatusCode();
            var callResponse = await postResponse.Content.ReadAsStringAsync(cts.Token);
        }
        else {
            using var postResponse = await client.PostAsync(new Uri(baseUri, "send/sports/winter/"), JsonContent.Create(message), cts.Token);
            postResponse.EnsureSuccessStatusCode();
        }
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
*/

