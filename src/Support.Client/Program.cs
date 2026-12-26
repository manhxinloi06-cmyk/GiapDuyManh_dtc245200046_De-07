using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Support.Shared.Contracts;

var apiBaseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://localhost:5000";
var notificationBaseUrl = args.Length > 1 ? args[1].TrimEnd('/') : "http://localhost:5200";

using var http = new HttpClient
{
    BaseAddress = new Uri(apiBaseUrl)
};

Console.WriteLine("=== Support.Client (Chapter 8 - Containerized, Health Check & Idempotency) ===");
Console.WriteLine($"Support.Api URL:          {apiBaseUrl}");
Console.WriteLine($"Notification.Service URL: {notificationBaseUrl}\n");

// 0. Kiem tra /health cua cac dich vu
var apiHealth = await http.GetStringAsync("/health");
using var notifHttp = new HttpClient { BaseAddress = new Uri(notificationBaseUrl) };
var notifHealth = await notifHttp.GetStringAsync("/health");
Console.WriteLine($"0. Health Check -> Support.Api: {apiHealth} | Notification.Service: {notifHealth}");

// 1. Thiet lap ket noi SignalR toi Notification.Service voi WithAutomaticReconnect
await using var connection = new HubConnectionBuilder()
    .WithUrl($"{notificationBaseUrl}/hubs/tickets")
    .WithAutomaticReconnect()
    .Build();

var assignedTcs = new TaskCompletionSource();
var resolvedTcs = new TaskCompletionSource();

connection.On<TicketStatusChangedMessage>("TicketStatusChanged", message =>
{
    var assignee = string.IsNullOrWhiteSpace(message.AssignedGroup)
        ? ""
        : $" | Group: {message.AssignedGroup} ({message.AssignedAgent})";
    Console.WriteLine(
        $"[SignalR {message.UpdatedAt:HH:mm:ss}] Ticket {message.TicketId}: {message.OldStatus} -> {message.NewStatus}{assignee} | Note: {message.Note}");

    if (message.NewStatus == TicketStatuses.Assigned)
    {
        assignedTcs.TrySetResult();
    }

    if (message.NewStatus == TicketStatuses.Resolved)
    {
        resolvedTcs.TrySetResult();
    }
});

connection.Reconnecting += _ =>
{
    Console.WriteLine("[SignalR Lifecycle] Dang thu ket noi lai...");
    return Task.CompletedTask;
};

connection.Closed += _ =>
{
    Console.WriteLine("[SignalR Lifecycle] Ket noi SignalR da dong.");
    return Task.CompletedTask;
};

await connection.StartAsync();
Console.WriteLine("1. Da ket noi SignalR Hub (/hubs/tickets).");

// 2. Dang ky theo doi theo userId
const string currentUser = "user03";
await connection.InvokeAsync("WatchUser", currentUser);
Console.WriteLine($"2. Da dang ky nhom SignalR cho nguoi dung '{currentUser}'.\n");

// 3. Tao yeu cau ho tro moi qua REST API kem Idempotency-Key
Console.WriteLine("3. Gui POST /tickets (kem Idempotency-Key) de tao yeu cau moi...");
var createRequest = new CreateTicketRequest(
    UserId: currentUser,
    Title: "Can ho tro cai dat VPN",
    Content: "Huong dan cau hinh VPN cho may tinh ca nhan khi lam viec tu xa",
    Priority: "High");

var idempotencyKey = $"req-{Guid.NewGuid():N}";
using var createMsg = new HttpRequestMessage(HttpMethod.Post, "/tickets")
{
    Content = JsonContent.Create(createRequest)
};
createMsg.Headers.Add("Idempotency-Key", idempotencyKey);

var createResponse = await http.SendAsync(createMsg);
if (!createResponse.IsSuccessStatusCode)
{
    await PrintApiErrorAsync(createResponse);
    return;
}

var created = await createResponse.Content.ReadFromJsonAsync<TicketDetailDto>();
Console.WriteLine($"   API tra ve {(int)createResponse.StatusCode} {createResponse.StatusCode}: Ticket {created!.Id} (trang thai ban dau: {created.Status})");

// Thu gui lai cung Idempotency-Key de kiem tra chong trung lap
using var retryMsg = new HttpRequestMessage(HttpMethod.Post, "/tickets")
{
    Content = JsonContent.Create(createRequest)
};
retryMsg.Headers.Add("Idempotency-Key", idempotencyKey);
var retryResponse = await http.SendAsync(retryMsg);
var retried = await retryResponse.Content.ReadFromJsonAsync<TicketDetailDto>();
Console.WriteLine($"   Retry cung Idempotency-Key -> TicketId tra ve: {retried?.Id} (Trung khop: {retried?.Id == created.Id})");

// 4. Theo doi rieng ticket vua tao va cho Assignment.Worker xu ly bat dong bo qua RabbitMQ
await connection.InvokeAsync("WatchTicket", created.Id.ToString());
Console.WriteLine("   Dang cho Assignment.Worker xu ly phan loai qua RabbitMQ...");
var assignedResult = await Task.WhenAny(assignedTcs.Task, Task.Delay(TimeSpan.FromSeconds(4)));
if (assignedResult != assignedTcs.Task)
{
    Console.WriteLine("   [Luu y] Chua nhan duoc thong bao Assigned (RabbitMQ hoac Assignment.Worker co the chua chay).");
}

Console.WriteLine("\n4. Cap nhat trang thai InProgress -> Resolved qua PATCH /tickets/{id}/status...");
await http.PatchAsJsonAsync(
    $"/tickets/{created.Id}/status",
    new UpdateTicketStatusRequest("InProgress", "agent-it-01", "Dang ho tro cau hinh VPN"));

await Task.Delay(300);

await http.PatchAsJsonAsync(
    $"/tickets/{created.Id}/status",
    new UpdateTicketStatusRequest("Resolved", "agent-it-01", "Da hoan tat cai dat VPN thanh cong"));

await Task.WhenAny(resolvedTcs.Task, Task.Delay(TimeSpan.FromSeconds(5)));

// 5. Dong bo lai trang thai cuoi cung bang REST API
var latest = await http.GetFromJsonAsync<TicketDetailDto>($"/tickets/{created.Id}");
Console.WriteLine($"\n5. Trang thai cuoi doc lai bang REST: {latest?.Status} (So lich su: {latest?.History.Count})");

// 6. Truy van GraphQL linh hoat theo truong (Chapter 4)
Console.WriteLine("\n6. Truy van GraphQL theo tung man hinh:");
var compactQuery = """
query {
  tickets {
    id
    title
    status
  }
}
""";

var dashboardQuery = """
query {
  tickets {
    id
    userId
    title
    priority
    status
    assignedGroup
    assignedAgent
    historyCount
  }
}
""";

await SendGraphqlQueryAsync(http, "Truy van rut gon (id, title, status)", compactQuery);
await SendGraphqlQueryAsync(http, "Truy van dashboard (kem assignedGroup, assignedAgent, historyCount)", dashboardQuery);

static async Task SendGraphqlQueryAsync(HttpClient http, string label, string query)
{
    Console.WriteLine($"\n   --- {label} ---");
    var resp = await http.PostAsJsonAsync("/graphql", new GraphqlRequestDto(query));
    var body = await resp.Content.ReadFromJsonAsync<GraphqlResponseDto>();
    if (!resp.IsSuccessStatusCode)
    {
        Console.WriteLine($"   Loi {(int)resp.StatusCode}: {string.Join(", ", body?.Errors ?? [])}");
        return;
    }

    var formatted = JsonSerializer.Serialize(body?.Data, new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(formatted);
}

static async Task PrintApiErrorAsync(HttpResponseMessage response)
{
    if (response.IsSuccessStatusCode) return;
    var error = await response.Content.ReadFromJsonAsync<ApiError>();
    Console.WriteLine($"{error?.Code} - {error?.Message}");
}

record GraphqlRequestDto(string Query);
record GraphqlResponseDto(JsonElement? Data, string[]? Errors);
