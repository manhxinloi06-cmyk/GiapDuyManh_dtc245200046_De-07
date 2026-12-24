using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Shared.Contracts;

namespace Notification.Service;

public sealed class NotificationStore
{
    private readonly ConcurrentDictionary<Guid, List<TicketStatusChangedMessage>> _byTicket = new();
    private readonly Lock _lock = new();

    public void Save(TicketStatusChangedMessage message)
    {
        lock (_lock)
        {
            var list = _byTicket.GetOrAdd(message.TicketId, _ => []);
            list.Add(message);
        }
    }

    public IReadOnlyList<TicketStatusChangedMessage> GetByTicket(Guid ticketId)
    {
        lock (_lock)
        {
            return _byTicket.TryGetValue(ticketId, out var list) ? list.ToList() : [];
        }
    }
}

public sealed class TicketHub : Hub
{
    public Task WatchTicket(string ticketId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, TicketHubGroups.ForTicket(ticketId));

    public Task WatchUser(string userId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, TicketHubGroups.ForUser(userId));
}

public static class TicketHubGroups
{
    public static string ForTicket(Guid ticketId) => ForTicket(ticketId.ToString());
    public static string ForTicket(string ticketId) => $"ticket:{ticketId}";
    public static string ForUser(string userId) => $"user:{userId.Trim().ToLowerInvariant()}";
}

public sealed class RabbitMqTicketEventSubscriber(
    IConfiguration configuration,
    IHubContext<TicketHub> hubContext,
    NotificationStore store,
    ILogger<RabbitMqTicketEventSubscriber> logger) : BackgroundService
{
    private readonly string _hostName = configuration["RabbitMq:HostName"] ?? "localhost";
    private readonly ConcurrentDictionary<string, byte> _processedEventIds = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _hostName,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
        };

        IConnection? connection = null;
        while (connection is null && !stoppingToken.IsCancellationRequested)
        {
            try
            {
                connection = await factory.CreateConnectionAsync(stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning("Chua ket noi duoc RabbitMQ ({Message}). Thu lai sau 3 giay...", ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
            }
        }

        if (connection is null)
        {
            return;
        }

        await using var conn = connection;
        await using var channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.TicketEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.NotificationQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueBindAsync(
            queue: MessagingNames.NotificationQueue,
            exchange: MessagingNames.TicketEventsExchange,
            routingKey: MessagingNames.TicketAllEventsPattern,
            arguments: null,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            TicketEvent? ticketEvent = null;
            try
            {
                var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
                ticketEvent = JsonSerializer.Deserialize<TicketEvent>(json);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Su kien JSON khong hop le, loai bo khoi hang doi.");
            }

            if (ticketEvent is null)
            {
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                return;
            }

            // Idempotency: bo qua neu EventId da duoc xu ly truoc do
            if (!_processedEventIds.TryAdd(ticketEvent.EventId, 0))
            {
                logger.LogInformation("Bo qua su kien trung lap EventId={EventId}", ticketEvent.EventId);
                await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                return;
            }

            var notification = new TicketStatusChangedMessage(
                ticketEvent.TicketId,
                ticketEvent.UserId,
                ticketEvent.OldStatus,
                ticketEvent.NewStatus,
                ticketEvent.AssignedGroup,
                ticketEvent.AssignedAgent,
                ticketEvent.Note,
                ticketEvent.Timestamp);

            store.Save(notification);

            await hubContext.Clients
                .Groups(TicketHubGroups.ForTicket(notification.TicketId), TicketHubGroups.ForUser(notification.UserId))
                .SendAsync("TicketStatusChanged", notification, stoppingToken);

            logger.LogInformation(
                "Da day thong bao SignalR cho su kien {EventType} (EventId={EventId}, Ticket={TicketId}, {Old} -> {New})",
                ticketEvent.EventType, ticketEvent.EventId, ticketEvent.TicketId, ticketEvent.OldStatus, ticketEvent.NewStatus);

            await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.NotificationQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Notification.Service dang lang nghe Topic Exchange '{Exchange}' voi pattern '{Pattern}' (Queue: {Queue})",
            MessagingNames.TicketEventsExchange, MessagingNames.TicketAllEventsPattern, MessagingNames.NotificationQueue);

        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}
