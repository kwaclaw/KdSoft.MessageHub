using Avalonia;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Markup.Xaml;
using Microsoft.Extensions.DependencyInjection;

namespace KdSoft.MessageHub.XPlatDemoClient
{
    public partial class App: Application
    {
        public IServiceProvider? ServiceProvider { get; internal set; }

        public override void Initialize() {
            AvaloniaXamlLoader.Load(this);
        }

        public override void OnFrameworkInitializationCompleted() {
            if (ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktop) {
                desktop.MainWindow = new MainWindow {
                    DataContext = ServiceProvider?.GetRequiredService<DemoClientService>()
                };
            }

            base.OnFrameworkInitializationCompleted();
        }
    }
}