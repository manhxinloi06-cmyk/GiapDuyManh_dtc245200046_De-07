using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Support.Shared.Contracts;

namespace Support.Api;

public sealed class RabbitMqPublisher(
    IConfiguration configuration,
    ILogger<RabbitMqPublisher> logger) : IAsyncDisposable
{
    private readonly string _hostName = configuration["RabbitMq:HostName"] ?? "localhost";
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private IConnection? _connection;

    public async Task<bool> TryPublishAssignmentJobAsync(
        TicketAssignmentJobMessage job,
        CancellationToken cancellationToken)
    {
        try
        {
            var connection = await GetOrCreateConnectionAsync(cancellationToken);
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            await channel.QueueDeclareAsync(
                queue: MessagingNames.TicketAssignmentQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null,
                cancellationToken: cancellationToken);

            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(job));
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = job.TicketId.ToString(),
                Persistent = true
            };

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: MessagingNames.TicketAssignmentQueue,
                mandatory: false,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);

            logger.LogInformation(
                "Published TicketAssignmentJobMessage {TicketId} to RabbitMQ queue {Queue}",
                job.TicketId, MessagingNames.TicketAssignmentQueue);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "RabbitMQ unavailable when publishing ticket {TicketId} to queue {Queue}. Ticket remains in New status.",
                job.TicketId, MessagingNames.TicketAssignmentQueue);
            return false;
        }
    }

    public async Task<bool> TryPublishTicketEventAsync(
        TicketEvent ticketEvent,
        string routingKey,
        CancellationToken cancellationToken)
    {
        try
        {
            var connection = await GetOrCreateConnectionAsync(cancellationToken);
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            await channel.ExchangeDeclareAsync(
                exchange: MessagingNames.TicketEventsExchange,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                arguments: null,
                cancellationToken: cancellationToken);

            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(ticketEvent));
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = ticketEvent.EventId,
                Type = ticketEvent.EventType,
                Persistent = true
            };

            await channel.BasicPublishAsync(
                exchange: MessagingNames.TicketEventsExchange,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);

            logger.LogInformation(
                "Published event {EventType} (EventId={EventId}) for ticket {TicketId} to exchange {Exchange}",
                ticketEvent.EventType, ticketEvent.EventId, ticketEvent.TicketId, MessagingNames.TicketEventsExchange);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "RabbitMQ unavailable when publishing event {EventType} for ticket {TicketId}.",
                ticketEvent.EventType, ticketEvent.TicketId);
            return false;
        }
    }

    private async Task<IConnection> GetOrCreateConnectionAsync(CancellationToken cancellationToken)
    {
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync();
            }

            var factory = new ConnectionFactory
            {
                HostName = _hostName,
                AutomaticRecoveryEnabled = true,
                NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
            };

            _connection = await factory.CreateConnectionAsync(cancellationToken);
            return _connection;
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.DisposeAsync();
        }
        _connectionLock.Dispose();
    }
}
