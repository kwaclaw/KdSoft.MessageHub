using KdSoft.MessageHub.WebDemo.Services;
using Microsoft.Extensions.FileProviders;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddRazorPages();

builder.Services.Configure<SubscriptionOptions>(builder.Configuration.GetSection("SubscriptionOptions"));
builder.Services.AddSingleton<SubscriptionManager>();
builder.Services.AddSingleton<TopicManager>();
builder.Services.AddSingleton<MessageService>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment()) {
    app.UseExceptionHandler("/Home/Error");
    // The default HSTS value is 30 days. You may want to change this for production scenarios, see https://aka.ms/aspnetcore-hsts.
    app.UseHsts();
}

string nodeModulesPath = Path.Combine(builder.Environment.ContentRootPath, "..", "node_modules");
app.UseStaticFiles(new StaticFileOptions() {
    FileProvider = new PhysicalFileProvider(nodeModulesPath),
    RequestPath = new PathString("/node_modules") // Maps to http://<app_url>/node_modules
});

app.UseHttpsRedirection();
app.UseRouting();

app.UseAuthorization();

app.MapStaticAssets();

app.MapRazorPages().WithStaticAssets();

app.MapControllers();

app.Run();
