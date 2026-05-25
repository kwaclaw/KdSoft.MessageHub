using Avalonia.Controls;
using Avalonia.Input;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    public partial class MainWindow: Window
    {
        public MainWindow() {
            InitializeComponent();
        }

        async void handleSubscribeEvent(string topic) {
            var dcs = (DemoClientService?)DataContext;
            try {
                if (dcs != null) {
                    var subscribeTask = dcs.StartSubscription(topic);
                    if (subscribeTask == null) {
                        dcs.Logger.LogWarning("Already subscribed to topic {topic}", topic);
                    }
                }
            }
            catch (Exception ex) {
                dcs?.Logger.LogError(ex, "Error subscribing to topic {topic}", topic);
            }
        }

        void Subscribe_Click(object? sender, Avalonia.Interactivity.RoutedEventArgs e) {
            var normalizedTopic = this.SubscriptionTxt.Text?.Trim().TrimEnd('/').ToLowerInvariant() ?? string.Empty;
            handleSubscribeEvent(normalizedTopic);
        }

        void SubscriptionTxt_KeyDown(object? sender, KeyEventArgs e) {
            if (e.Key == Key.Enter) {
                var normalizedTopic = this.SubscriptionTxt.Text?.Trim().TrimEnd('/').ToLowerInvariant() ?? string.Empty;
                handleSubscribeEvent(normalizedTopic);
            }
        }

        void Unsubscribe_Click(object? sender, Avalonia.Interactivity.RoutedEventArgs e) {
            var source = (Button?)sender;
            var dhc = (DemoHubClient?)source?.DataContext;
            var dcs = (DemoClientService?)DataContext;
            if (dhc != null && dcs != null) {
                dcs.StopSubscription(dhc.Topic);
            }
        }
    }
}