using System.Text.Json;
using KdSoft.MessageHub.WebDemo.Services;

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

app.UseHttpsRedirection();
app.UseRouting();

app.UseAuthorization();

app.MapStaticAssets();

app.MapRazorPages().WithStaticAssets();

app.MapControllers();

app.Run();
