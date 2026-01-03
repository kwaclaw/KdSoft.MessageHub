namespace KdSoft.MessageHub.Tests
{
    public class TopicTests(ITestOutputHelper output)
    {
        class TestTopic: Abstractions.Topic<TestTopic>
        {
            public int Count { get; private set; }

            public static TestTopic Create(string topic, int count) {
                var result = Abstractions.Topic<TestTopic>.Create(topic);
                result.Count = count;
                return result;
            }
        }

        [Fact]
        public void TestFactoryMethod() {
            var tt = TestTopic.Create("test-topic", 35);
            output.WriteLine($"Created topic: {tt.TopicPath}, {tt.Count}");
        }
    }
}
