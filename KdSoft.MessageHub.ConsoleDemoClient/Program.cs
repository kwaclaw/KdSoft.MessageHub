using System.Net.ServerSentEvents;

Console.WriteLine("Hello, World!");

using HttpClient client = new();
using Stream stream = await client.GetStreamAsync("https://localhost:7000/message/subscribe/topic1/topic2?subscriberId=123");
await foreach (SseItem<string> item in SseParser.Create(stream).EnumerateAsync()) {
    Console.WriteLine(item.Data);
}

