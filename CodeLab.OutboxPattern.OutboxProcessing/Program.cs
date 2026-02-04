using CodeLab.OutboxPattern.OutboxProcessing;
using CodeLab.OutboxPattern.OutboxProcessing.Outbox;
using MassTransit;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();

builder.AddNpgsqlDataSource("outbox-db");
builder.AddSeqEndpoint("seq", static settings =>
{
    settings.DisableHealthChecks = true;
});
//builder.AddRabbitMQClient(connectionName: "Queue");

builder.Services.AddScoped<OutboxProcessor>();
builder.Services.AddSingleton<DatabaseInitializer>();

var rabbitMQConnection = builder.Configuration.GetConnectionString("Queue");

builder.Services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host(builder.Configuration.GetConnectionString("Queue"));

        cfg.ConfigureEndpoints(context);
    });
});

builder.Services.AddHostedService<OutboxBackgroundService>();

var host = builder.Build();

await host.Services.GetRequiredService<DatabaseInitializer>().Execute();

host.Run();