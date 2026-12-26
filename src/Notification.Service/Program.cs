using Notification.Service;
using Support.Shared.Contracts;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHealthChecks();
builder.Services.AddSignalR();
builder.Services.AddSingleton<NotificationStore>();
builder.Services.AddHostedService<RabbitMqTicketEventSubscriber>();

var app = builder.Build();

app.MapHealthChecks("/health");

app.MapGet("/", () => Results.Ok(new
{
    service = "Notification.Service",
    status = "running",
    stage = "Chapter 7 - Event-Driven Pub/Sub Subscriber + SignalR Hub",
    hub = "/hubs/tickets",
    exchange = MessagingNames.TicketEventsExchange,
    pattern = MessagingNames.TicketAllEventsPattern
}));

app.MapGet("/notifications/{ticketId:guid}", (Guid ticketId, NotificationStore store) =>
    Results.Ok(store.GetByTicket(ticketId)));

app.MapHub<TicketHub>("/hubs/tickets");

app.Run();
