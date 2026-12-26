using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Polly;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Shared.Contracts;

var builder = Host.CreateApplicationBuilder(args);

var supportApiBaseUrl = (builder.Configuration["SupportApi:BaseUrl"] ?? "http://localhost:5000").TrimEnd('/');

builder.Services.AddHttpClient("SupportApi", client =>
{
    client.BaseAddress = new Uri(supportApiBaseUrl);
    client.Timeout = TimeSpan.FromSeconds(5);
})
.AddStandardResilienceHandler(options =>
{
    options.Retry.MaxRetryAttempts = 3;
    options.Retry.BackoffType = DelayBackoffType.Exponential;
    options.Retry.UseJitter = true;
});

builder.Services.AddHostedService<AssignmentWorkerService>();

var host = builder.Build();
await host.RunAsync();

public sealed class AssignmentWorkerService(
    IConfiguration configuration,
    IHttpClientFactory httpClientFactory,
    ILogger<AssignmentWorkerService> logger) : BackgroundService
{
    private readonly string _rabbitMqHostName = configuration["RabbitMq:HostName"] ?? "localhost";
    private int _processedCount;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation(
            "Assignment.Worker starting. PID={Pid}, RabbitMqHost={RabbitMqHost}",
            Environment.ProcessId, _rabbitMqHostName);

        var factory = new ConnectionFactory
        {
            HostName = _rabbitMqHostName,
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

        await channel.QueueDeclareAsync(
            queue: MessagingNames.TicketAssignmentQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.TicketEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            TicketAssignmentJobMessage? job = null;
            try
            {
                var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
                job = JsonSerializer.Deserialize<TicketAssignmentJobMessage>(json);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Thong diep JSON khong hop le, loai bo khoi hang doi.");
            }

            if (job is null)
            {
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
                return;
            }

            var isHighPriority = job.Priority.Equals(TicketPriorities.Urgent, StringComparison.OrdinalIgnoreCase)
                || job.Priority.Equals(TicketPriorities.High, StringComparison.OrdinalIgnoreCase);

            var (group, agent) = ClassifyAndAssign($"{job.Title} {job.Content}", isHighPriority);
            var note = $"Worker phan loai bat dong bo qua RabbitMQ: gan cho {group} ({agent})";

            await Task.Delay(TimeSpan.FromMilliseconds(500), stoppingToken);

            try
            {
                var http = httpClientFactory.CreateClient("SupportApi");
                var response = await http.PatchAsJsonAsync(
                    $"/tickets/{job.TicketId}/assign",
                    new AssignTicketInternalRequest(group, agent, "Assignment.Worker", note),
                    stoppingToken);

                if (!response.IsSuccessStatusCode)
                {
                    logger.LogWarning(
                        "Support.Api tra ve StatusCode={StatusCode} cho TicketId={TicketId}. Tra lai hang doi.",
                        (int)response.StatusCode, job.TicketId);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                    await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true, cancellationToken: stoppingToken);
                    return;
                }

                var assignedEvent = new TicketEvent(
                    EventId: Guid.NewGuid().ToString(),
                    EventType: MessagingNames.TicketAssignedRoutingKey,
                    Version: "1.0",
                    TicketId: job.TicketId,
                    UserId: job.UserId,
                    OldStatus: TicketStatuses.New,
                    NewStatus: TicketStatuses.Assigned,
                    AssignedGroup: group,
                    AssignedAgent: agent,
                    Note: note,
                    Timestamp: DateTimeOffset.UtcNow);

                var eventBody = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(assignedEvent));
                var eventProperties = new BasicProperties
                {
                    ContentType = "application/json",
                    MessageId = assignedEvent.EventId,
                    Type = assignedEvent.EventType,
                    Persistent = true
                };

                await channel.BasicPublishAsync(
                    exchange: MessagingNames.TicketEventsExchange,
                    routingKey: MessagingNames.TicketAssignedRoutingKey,
                    mandatory: false,
                    basicProperties: eventProperties,
                    body: eventBody,
                    cancellationToken: stoppingToken);

                var count = Interlocked.Increment(ref _processedCount);
                logger.LogInformation(
                    "Assigned TicketId={TicketId}, Priority={Priority}, Group={Group}, Agent={Agent}, ProcessedCount={Count}",
                    job.TicketId, job.Priority, group, agent, count);

                await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "Loi goi Support.Api cho TicketId={TicketId}. Tra lai hang doi de thu lai.",
                    job.TicketId);
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true, cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.TicketAssignmentQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation("Assignment.Worker dang lang nghe hang doi '{Queue}'...", MessagingNames.TicketAssignmentQueue);
        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        logger.LogInformation("Assignment.Worker dang dung (graceful shutdown). Tong so ticket da xu ly: {ProcessedCount}", _processedCount);
        await base.StopAsync(cancellationToken);
    }

    private static (string Group, string Agent) ClassifyAndAssign(string rawText, bool isHighPriority)
    {
        var text = rawText.ToLowerInvariant();

        if (text.Contains("thanh toan") || text.Contains("hoa don") || text.Contains("vnpay") || text.Contains("billing"))
        {
            return ("Billing-Team", isHighPriority ? "agent-billing-senior" : "agent-billing-01");
        }

        if (text.Contains("dang nhap") || text.Contains("mat khau") || text.Contains("vpn") || text.Contains("tai khoan") || text.Contains("login"))
        {
            return ("IT-Access-Team", isHighPriority ? "agent-it-lead" : "agent-it-01");
        }

        return ("General-Support", isHighPriority ? "agent-support-senior" : "agent-support-01");
    }
}
