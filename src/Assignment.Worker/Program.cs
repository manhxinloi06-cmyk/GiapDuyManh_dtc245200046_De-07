using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Shared.Contracts;

var rabbitMqHostName = Environment.GetEnvironmentVariable("RabbitMq__HostName") ?? "localhost";
var supportApiBaseUrl = (Environment.GetEnvironmentVariable("SupportApi__BaseUrl") ?? "http://localhost:5000").TrimEnd('/');

using var http = new HttpClient
{
    BaseAddress = new Uri(supportApiBaseUrl),
    Timeout = TimeSpan.FromSeconds(5)
};

var factory = new ConnectionFactory
{
    HostName = rabbitMqHostName,
    AutomaticRecoveryEnabled = true,
    NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
};

Console.WriteLine("=== Assignment.Worker (Chapter 6 - RabbitMQ Consumer) ===");
Console.WriteLine($"RabbitMQ Host: {rabbitMqHostName}");
Console.WriteLine($"Support.Api URL: {supportApiBaseUrl}");

IConnection? connection = null;
while (connection is null)
{
    try
    {
        connection = await factory.CreateConnectionAsync();
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[Wait] Chua ket noi duoc RabbitMQ ({ex.Message}). Thu lai sau 3 giay...");
        await Task.Delay(TimeSpan.FromSeconds(3));
    }
}

await using var conn = connection;
await using var channel = await conn.CreateChannelAsync();

await channel.QueueDeclareAsync(
    queue: MessagingNames.TicketAssignmentQueue,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

await channel.ExchangeDeclareAsync(
    exchange: MessagingNames.TicketEventsExchange,
    type: ExchangeType.Topic,
    durable: true,
    autoDelete: false,
    arguments: null);

await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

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
        Console.WriteLine($"[Error] Thong diep JSON khong hop le: {ex.Message}");
    }

    if (job is null)
    {
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
        return;
    }

    var isHighPriority = job.Priority.Equals(TicketPriorities.Urgent, StringComparison.OrdinalIgnoreCase)
        || job.Priority.Equals(TicketPriorities.High, StringComparison.OrdinalIgnoreCase);

    var (group, agent) = ClassifyAndAssign($"{job.Title} {job.Content}", isHighPriority);
    var note = $"Worker phan loai bat dong bo qua RabbitMQ: gan cho {group} ({agent})";

    await Task.Delay(TimeSpan.FromMilliseconds(500));

    try
    {
        var response = await http.PatchAsJsonAsync(
            $"/tickets/{job.TicketId}/assign",
            new AssignTicketInternalRequest(group, agent, "Assignment.Worker", note));

        if (!response.IsSuccessStatusCode)
        {
            Console.WriteLine($"[Retry] Support.Api tra ve {(int)response.StatusCode} cho ticket {job.TicketId}. Tra lai hang doi.");
            await Task.Delay(TimeSpan.FromSeconds(1));
            await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true);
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
            body: eventBody);

        Console.WriteLine($"[Assigned] Ticket {job.TicketId} (Priority={job.Priority}) -> {group} ({agent}). Da phat event '{MessagingNames.TicketAssignedRoutingKey}'.");
        await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[Retry] Khong goi duoc Support.Api cho ticket {job.TicketId}: {ex.Message}. Tra lai hang doi.");
        await Task.Delay(TimeSpan.FromSeconds(1));
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true);
    }
};

await channel.BasicConsumeAsync(
    queue: MessagingNames.TicketAssignmentQueue,
    autoAck: false,
    consumer: consumer);

Console.WriteLine($"Dang lang nghe hang doi '{MessagingNames.TicketAssignmentQueue}'...");
Console.WriteLine("Nhan Ctrl+C de dung worker.");

await Task.Delay(Timeout.InfiniteTimeSpan);

static (string Group, string Agent) ClassifyAndAssign(string rawText, bool isHighPriority)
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
