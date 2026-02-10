using System.Text.Json;
using System.Text.Json.Serialization;

namespace KdSoft.MessageHub
{
    public class HubClientOptions
    {
        public JsonSerializerOptions SerializerOptions { get; set; } = new(JsonSerializerDefaults.Web) {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };

        public virtual string? SubscriberId { get; set; }

        public virtual TimeSpan ResponseTimeout { get; set; } = TimeSpan.FromSeconds(8);
    }
}
