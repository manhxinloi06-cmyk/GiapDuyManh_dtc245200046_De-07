using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.SignalR;
using Support.Api;
using Support.Shared.Contracts;
using SupportSystem.Grpc;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<TicketStore>();
builder.Services.AddSingleton<SimpleGraphqlExecutor>();
builder.Services.AddSignalR();

var assignmentGrpcUrl = builder.Configuration["GrpcSettings:AssignmentServiceUrl"]
    ?? "http://localhost:5101";

builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(assignmentGrpcUrl));
builder.Services.AddSingleton(provider =>
    new AssignmentService.AssignmentServiceClient(provider.GetRequiredService<GrpcChannel>()));

var app = builder.Build();

app.MapGet("/", () => Results.Ok(new
{
    service = "Support.Api",
    status = "running",
    stage = "Chapter 5 - REST + SignalR + GraphQL + gRPC Assignment",
    hub = "/hubs/tickets",
    graphqlEndpoint = "/graphql",
    assignmentGrpcUrl
}));

// 1. Tao yeu cau ho tro moi va goi Assignment.GrpcService noi bo
app.MapPost("/tickets", async (
    CreateTicketRequest request,
    TicketStore store,
    AssignmentService.AssignmentServiceClient assignmentClient,
    IHubContext<TicketHub> hubContext,
    HttpContext httpContext,
    ILogger<Program> logger) =>
{
    if (string.IsNullOrWhiteSpace(request.UserId))
    {
        return Results.BadRequest(new ApiError("INVALID_USER_ID", "Ma nguoi gui (UserId) khong duoc de trong."));
    }

    if (string.IsNullOrWhiteSpace(request.Title) || string.IsNullOrWhiteSpace(request.Content))
    {
        return Results.BadRequest(new ApiError("INVALID_TICKET_CONTENT", "Tieu de va noi dung yeu cau khong duoc de trong."));
    }

    var priority = string.IsNullOrWhiteSpace(request.Priority)
        ? TicketPriorities.Medium
        : request.Priority.Trim();

    if (!TicketPriorities.IsValid(priority))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_PRIORITY",
            $"Muc uu tien khong hop le. Gia tri cho phep: {string.Join(", ", TicketPriorities.All)}."));
    }

    var created = store.Create(
        request.UserId.Trim(),
        request.Title.Trim(),
        request.Content.Trim(),
        TicketPriorities.Normalize(priority));

    logger.LogInformation("Created ticket {TicketId} for user {UserId} with priority {Priority}",
        created.Id, created.UserId, created.Priority);

    await PublishTicketNotificationAsync(hubContext, new TicketStatusChangedMessage(
        created.Id,
        created.UserId,
        "None",
        created.Status,
        created.AssignedGroup,
        created.AssignedAgent,
        "Tao yeu cau ho tro moi",
        created.UpdatedAt));

    try
    {
        var grpcReply = await assignmentClient.AssignTicketAsync(
            new AssignTicketRequest
            {
                TicketId = created.Id.ToString(),
                UserId = created.UserId,
                Title = created.Title,
                Content = created.Content,
                Priority = created.Priority
            },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: httpContext.RequestAborted);

        var assigned = store.AssignTicket(
            created.Id,
            grpcReply.AssignedGroup,
            grpcReply.AssignedAgent,
            grpcReply.Note);

        if (assigned is not null)
        {
            created = assigned;
            logger.LogInformation(
                "Ticket {TicketId} assigned via gRPC to {Group} ({Agent})",
                created.Id, created.AssignedGroup, created.AssignedAgent);

            await PublishTicketNotificationAsync(hubContext, new TicketStatusChangedMessage(
                created.Id,
                created.UserId,
                TicketStatuses.New,
                created.Status,
                created.AssignedGroup,
                created.AssignedAgent,
                grpcReply.Note,
                created.UpdatedAt));
        }
    }
    catch (RpcException ex)
    {
        // He thong van tiep tuc hoat dong o trang thai New neu Assignment.GrpcService tam dung
        logger.LogWarning(
            "Assignment.GrpcService unavailable for ticket {TicketId} ({StatusCode}): {Detail}. Ticket remains in New status.",
            created.Id, ex.StatusCode, ex.Status.Detail);
    }

    return Results.Created($"/tickets/{created.Id}", created);
});

// 2. Tra cuu danh sach yeu cau (ho tro loc theo status va priority)
app.MapGet("/tickets", (string? status, string? priority, TicketStore store) =>
{
    if (!string.IsNullOrWhiteSpace(status) && !TicketStatuses.IsValid(status))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_STATUS",
            $"Trang thai loc khong hop le. Gia tri cho phep: {string.Join(", ", TicketStatuses.All)}."));
    }

    if (!string.IsNullOrWhiteSpace(priority) && !TicketPriorities.IsValid(priority))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_PRIORITY",
            $"Muc uu tien loc khong hop le. Gia tri cho phep: {string.Join(", ", TicketPriorities.All)}."));
    }

    var list = store.GetAll(status, priority);
    return Results.Ok(list);
});

// 3. Tra cuu chi tiet yeu cau kem lich su thay doi
app.MapGet("/tickets/{id:guid}", (Guid id, TicketStore store) =>
{
    var ticket = store.GetById(id);
    return ticket is null
        ? Results.NotFound(new ApiError("TICKET_NOT_FOUND", $"Khong tim thay yeu cau voi ma {id}."))
        : Results.Ok(ticket);
});

// 4. Cap nhat trang thai yeu cau (New, Assigned, InProgress, Resolved)
app.MapPatch("/tickets/{id:guid}/status", async (
    Guid id,
    UpdateTicketStatusRequest request,
    TicketStore store,
    IHubContext<TicketHub> hubContext,
    ILogger<Program> logger) =>
{
    if (!TicketStatuses.IsValid(request.Status))
    {
        return Results.BadRequest(new ApiError(
            "INVALID_STATUS",
            $"Trang thai khong hop le. Gia tri cho phep: {string.Join(", ", TicketStatuses.All)}."));
    }

    var existing = store.GetById(id);
    if (existing is null)
    {
        return Results.NotFound(new ApiError("TICKET_NOT_FOUND", $"Khong tim thay yeu cau voi ma {id}."));
    }

    var normalizedStatus = TicketStatuses.Normalize(request.Status);
    var note = string.IsNullOrWhiteSpace(request.Note)
        ? $"Cap nhat trang thai sang {normalizedStatus}"
        : request.Note.Trim();

    var updated = store.UpdateStatus(
        id,
        normalizedStatus,
        string.IsNullOrWhiteSpace(request.UpdatedBy) ? "system" : request.UpdatedBy.Trim(),
        note);

    if (updated is null)
    {
        return Results.NotFound(new ApiError("TICKET_NOT_FOUND", $"Khong tim thay yeu cau voi ma {id}."));
    }

    logger.LogInformation("Updated ticket {TicketId} status from {OldStatus} to {Status}",
        id, existing.Status, normalizedStatus);

    await PublishTicketNotificationAsync(hubContext, new TicketStatusChangedMessage(
        updated.Id,
        updated.UserId,
        existing.Status,
        updated.Status,
        updated.AssignedGroup,
        updated.AssignedAgent,
        note,
        updated.UpdatedAt));

    return Results.Ok(updated);
});

// 5. Tra cuu danh sach yeu cau theo nguoi gui
app.MapGet("/users/{userId}/tickets", (string userId, TicketStore store) =>
{
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest(new ApiError("INVALID_USER_ID", "Ma nguoi dung khong hop le."));
    }

    var userTickets = store.GetByUserId(userId.Trim());
    return Results.Ok(userTickets);
});

// 6. Diem cuoi GraphQL duy nhat cho truy van linh hoat theo truong
app.MapPost("/graphql", (GraphqlRequest request, TicketStore store, SimpleGraphqlExecutor executor) =>
{
    var response = executor.Execute(request.Query, store.GetAllDetails());
    return response.HasErrors
        ? Results.BadRequest(response)
        : Results.Ok(response);
});

app.MapHub<TicketHub>("/hubs/tickets");

app.Run();

static Task PublishTicketNotificationAsync(
    IHubContext<TicketHub> hubContext,
    TicketStatusChangedMessage message)
{
    return Task.WhenAll(
        hubContext.Clients
            .Group(TicketHubGroups.ForTicket(message.TicketId))
            .SendAsync("TicketStatusChanged", message),
        hubContext.Clients
            .Group(TicketHubGroups.ForUser(message.UserId))
            .SendAsync("TicketStatusChanged", message));
}

sealed class TicketHub : Hub
{
    public Task WatchTicket(string ticketId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, TicketHubGroups.ForTicket(ticketId));

    public Task WatchUser(string userId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, TicketHubGroups.ForUser(userId));
}

static class TicketHubGroups
{
    public static string ForTicket(Guid ticketId) => ForTicket(ticketId.ToString());
    public static string ForTicket(string ticketId) => $"ticket:{ticketId}";
    public static string ForUser(string userId) => $"user:{userId.Trim().ToLowerInvariant()}";
}

sealed class TicketStore
{
    private readonly Lock _lock = new();
    private readonly List<TicketRecord> _tickets = [];

    public TicketStore()
    {
        SeedData();
    }

    private void SeedData()
    {
        var t1 = Create("user01", "Khong dang nhap duoc", "Khong the dang nhap vao he thong CRM sau khi doi mat khau", TicketPriorities.High);
        var t2 = Create("user02", "Loi thanh toan", "Giao dich bi treo khi xac nhan thanh toan qua cong VNPay", TicketPriorities.Urgent);
        UpdateStatus(t2.Id, TicketStatuses.InProgress, "agent-billing-01", "Dang kiem tra log cong thanh toan");
    }

    public TicketDetailDto Create(string userId, string title, string content, string priority)
    {
        var now = DateTimeOffset.UtcNow;
        var ticketId = Guid.NewGuid();
        var record = new TicketRecord
        {
            Id = ticketId,
            UserId = userId,
            Title = title,
            Content = content,
            Priority = priority,
            Status = TicketStatuses.New,
            CreatedAt = now,
            UpdatedAt = now,
            History =
            [
                new TicketHistoryDto(
                    Guid.NewGuid(),
                    ticketId,
                    "None",
                    TicketStatuses.New,
                    null,
                    null,
                    userId,
                    "Tao yeu cau ho tro moi",
                    now)
            ]
        };

        lock (_lock)
        {
            _tickets.Add(record);
            return record.ToDetailDto();
        }
    }

    public IReadOnlyList<TicketDto> GetAll(string? status, string? priority)
    {
        lock (_lock)
        {
            return _tickets
                .Where(t => string.IsNullOrWhiteSpace(status) || t.Status.Equals(status, StringComparison.OrdinalIgnoreCase))
                .Where(t => string.IsNullOrWhiteSpace(priority) || t.Priority.Equals(priority, StringComparison.OrdinalIgnoreCase))
                .OrderByDescending(t => t.CreatedAt)
                .Select(t => t.ToDto())
                .ToList();
        }
    }

    public IReadOnlyList<TicketDetailDto> GetAllDetails()
    {
        lock (_lock)
        {
            return _tickets
                .OrderByDescending(t => t.CreatedAt)
                .Select(t => t.ToDetailDto())
                .ToList();
        }
    }

    public TicketDetailDto? GetById(Guid id)
    {
        lock (_lock)
        {
            return _tickets.FirstOrDefault(t => t.Id == id)?.ToDetailDto();
        }
    }

    public IReadOnlyList<TicketDto> GetByUserId(string userId)
    {
        lock (_lock)
        {
            return _tickets
                .Where(t => t.UserId.Equals(userId, StringComparison.OrdinalIgnoreCase))
                .OrderByDescending(t => t.CreatedAt)
                .Select(t => t.ToDto())
                .ToList();
        }
    }

    public TicketDetailDto? AssignTicket(Guid id, string assignedGroup, string assignedAgent, string note)
    {
        lock (_lock)
        {
            var ticket = _tickets.FirstOrDefault(t => t.Id == id);
            if (ticket is null)
            {
                return null;
            }

            var oldStatus = ticket.Status;
            var now = DateTimeOffset.UtcNow;
            ticket.AssignedGroup = assignedGroup;
            ticket.AssignedAgent = assignedAgent;
            ticket.Status = TicketStatuses.Assigned;
            ticket.UpdatedAt = now;
            ticket.History.Add(new TicketHistoryDto(
                Guid.NewGuid(),
                ticket.Id,
                oldStatus,
                TicketStatuses.Assigned,
                assignedGroup,
                assignedAgent,
                "Assignment.GrpcService",
                note,
                now));

            return ticket.ToDetailDto();
        }
    }

    public TicketDetailDto? UpdateStatus(Guid id, string newStatus, string changedBy, string note)
    {
        lock (_lock)
        {
            var ticket = _tickets.FirstOrDefault(t => t.Id == id);
            if (ticket is null)
            {
                return null;
            }

            var oldStatus = ticket.Status;
            var now = DateTimeOffset.UtcNow;
            ticket.Status = newStatus;
            ticket.UpdatedAt = now;
            ticket.History.Add(new TicketHistoryDto(
                Guid.NewGuid(),
                ticket.Id,
                oldStatus,
                newStatus,
                ticket.AssignedGroup,
                ticket.AssignedAgent,
                changedBy,
                note,
                now));

            return ticket.ToDetailDto();
        }
    }

    private sealed class TicketRecord
    {
        public Guid Id { get; init; }
        public string UserId { get; init; } = "";
        public string Title { get; init; } = "";
        public string Content { get; init; } = "";
        public string Priority { get; init; } = TicketPriorities.Medium;
        public string Status { get; set; } = TicketStatuses.New;
        public string? AssignedGroup { get; set; }
        public string? AssignedAgent { get; set; }
        public DateTimeOffset CreatedAt { get; init; }
        public DateTimeOffset UpdatedAt { get; set; }
        public List<TicketHistoryDto> History { get; init; } = [];

        public TicketDto ToDto() => new(
            Id, UserId, Title, Content, Priority, Status, AssignedGroup, AssignedAgent, CreatedAt, UpdatedAt);

        public TicketDetailDto ToDetailDto() => new(
            Id, UserId, Title, Content, Priority, Status, AssignedGroup, AssignedAgent, CreatedAt, UpdatedAt, History.ToList());
    }
}
