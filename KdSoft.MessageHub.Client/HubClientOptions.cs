using System.Text.Json;
using System.Text.Json.Serialization;

namespace KdSoft.MessageHub.Client
{
    public class HubClientOptions
    {
        public required Uri BaseUrl { get; init; }

        string _name = "";
        public required string Name { get => _name; init => InitName(value); }

        protected virtual void InitName(string value) {
            _name = value;
        }

        public JsonSerializerOptions SerializerOptions { get; set; } = new(JsonSerializerDefaults.Web) {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };

        public virtual string? SubscriberId { get; set; }

        public virtual TimeSpan ResponseTimeout { get; set; } = TimeSpan.FromSeconds(8);

        public virtual HubClientOptions Clone(string? name = null) {
            var result = (HubClientOptions)MemberwiseClone();
            if (name is not null)
                result.InitName(name);
            return result;
        }
    }
}
