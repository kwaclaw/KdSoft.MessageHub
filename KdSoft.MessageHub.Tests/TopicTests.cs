using System.Text.Json;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Tests
{
    public class TopicTests
    {
        class TestTopic2: Abstractions.TopicBase<TestTopic2>
        {
            public int Count { get; private set; }

            public static TestTopic2 Create(string topic, int count) {
                var result = Abstractions.TopicBase<TestTopic2>.Create(topic);
                result.Count = count;
                return result;
            }
        }

        readonly ITestOutputHelper _output;
        readonly TestSubscriptionManager _subscriptionManager;
        readonly TestTopicManager _topicManager;

        public TopicTests(ITestOutputHelper output) {
            this._output = output;

            var loggerFactory = new LoggerFactory();
            var options = new JsonSerializerOptions {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
            };
            _subscriptionManager = new TestSubscriptionManager(
                keepAlivePeriod: TimeSpan.FromSeconds(15),
                inactivityPeriod: TimeSpan.FromMinutes(2),
                loggerFactory: loggerFactory,
                options: options);
            _topicManager = new TestTopicManager(_subscriptionManager);
        }


        [Fact]
        public void TestFactoryMethod() {
            var tt = TestTopic2.Create("test-topic", 35);
            _output.WriteLine($"Created topic: {tt.TopicPath}, {tt.Count}");
        }

        [Fact]
        public async Task TestTopicSubscription() {
            var topicPath = "topic1/topic2";
            var sub123 = _topicManager.SubscribeTopic(topicPath, "123");
            var sub456 = _topicManager.SubscribeTopic(topicPath, "456");
            _output.WriteLine($"Subscribed to topic: {topicPath}");

            foreach (var (subscription, topicBits) in _topicManager.GetSubscriptions(topicPath)) {
                _output.WriteLine($"Found subscription: {subscription.SubscriberId} on topic bits: {string.Join('/', (IReadOnlyList<string>)topicBits)}");
            }

            var runTask123 = Task.Run(async () => {
                while (await sub123.Channel.Reader.WaitToReadAsync(TestContext.Current.CancellationToken)) {
                    while (sub123.Channel.Reader.TryRead(out var msg)) {
                        _output.WriteLine($"{sub123.SubscriberId}: Received message: {msg.Data}");
                    }
                }
            }, TestContext.Current.CancellationToken);

            var runTask456 = Task.Run(async () => {
                while (await sub456.Channel.Reader.WaitToReadAsync(TestContext.Current.CancellationToken)) {
                    while (sub456.Channel.Reader.TryRead(out var msg)) {
                        _output.WriteLine($"{sub456.SubscriberId}: Received message: {msg.Data}");
                    }
                }
            }, TestContext.Current.CancellationToken);

            foreach (var (subscription, written) in _topicManager.TryWriteMessage<string>(topicPath, new Message<string> { Payload = "Hello, World!" })) {
                _output.WriteLine($"Message to {subscription.SubscriberId}: {(written ? "delivered" : "not delivered")}");
            }
            foreach (var (subscription, written) in _topicManager.TryWriteMessage<string>(topicPath, new Message<string> { Payload = "Hello, World!" }, false, "456")) {
                _output.WriteLine($"Message to {subscription.SubscriberId}: {(written ? "delivered" : "not delivered")}");
            }

            sub123.TryComplete();
            sub456.TryComplete();

            await Task.WhenAll(runTask123, runTask456);
        }
    }
}
