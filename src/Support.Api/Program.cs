using Support.Api;
using Support.Shared.Contracts;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHealthChecks();
builder.Services.AddSingleton<TicketStore>();
builder.Services.AddSingleton<SimpleGraphqlExecutor>();
builder.Services.AddSingleton<RabbitMqPublisher>();

var app = builder.Build();

app.MapHealthChecks("/health");

app.MapGet("/", () => Results.Ok(new
{
    service = "Support.Api",
    status = "running",
    stage = "Chapter 7 - Event-Driven Architecture & Pub/Sub",
    graphqlEndpoint = "/graphql",
    queue = MessagingNames.TicketAssignmentQueue,
    eventExchange = MessagingNames.TicketEventsExchange
}));

// 1. Tao yeu cau ho tro moi va dua vao hang doi RabbitMQ de Assignment.Worker xu ly bat dong bo
app.MapPost("/tickets", async (
    CreateTicketRequest request,
    TicketStore store,
    RabbitMqPublisher publisher,
    HttpRequest httpRequest,
    CancellationToken cancellationToken,
    ILogger<Program> logger) =>
{
    var idempotencyKey = httpRequest.Headers["Idempotency-Key"].FirstOrDefault()?.Trim();
    if (!string.IsNullOrWhiteSpace(idempotencyKey))
    {
        var existingByKey = store.GetByIdempotencyKey(idempotencyKey);
        if (existingByKey is not null)
        {
            logger.LogInformation("Idempotent replay detected for IdempotencyKey={IdempotencyKey}, TicketId={TicketId}",
                idempotencyKey, existingByKey.Id);
            return Results.Accepted($"/tickets/{existingByKey.Id}", existingByKey);
        }
    }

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
        TicketPriorities.Normalize(priority),
        idempotencyKey);

    logger.LogInformation("Created ticket {TicketId} for user {UserId} with priority {Priority}",
        created.Id, created.UserId, created.Priority);

    await publisher.TryPublishTicketEventAsync(
        new TicketEvent(
            EventId: Guid.NewGuid().ToString(),
            EventType: "ticket.created",
            Version: "1.0",
            TicketId: created.Id,
            UserId: created.UserId,
            OldStatus: "None",
            NewStatus: created.Status,
            AssignedGroup: created.AssignedGroup,
            AssignedAgent: created.AssignedAgent,
            Note: "Tao yeu cau ho tro moi",
            Timestamp: created.UpdatedAt),
        "ticket.created",
        cancellationToken);

    var job = new TicketAssignmentJobMessage(
        created.Id,
        created.UserId,
        created.Title,
        created.Content,
        created.Priority,
        created.CreatedAt);

    await publisher.TryPublishAssignmentJobAsync(job, cancellationToken);

    return Results.Accepted($"/tickets/{created.Id}", created);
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

// 4. Cap nhat trang thai yeu cau (New, Assigned, InProgress, Resolved) va phat su kien len Topic Exchange
app.MapPatch("/tickets/{id:guid}/status", async (
    Guid id,
    UpdateTicketStatusRequest request,
    TicketStore store,
    RabbitMqPublisher publisher,
    CancellationToken cancellationToken,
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

    await publisher.TryPublishTicketEventAsync(
        new TicketEvent(
            EventId: Guid.NewGuid().ToString(),
            EventType: MessagingNames.TicketStatusChangedRoutingKey,
            Version: "1.0",
            TicketId: updated.Id,
            UserId: updated.UserId,
            OldStatus: existing.Status,
            NewStatus: updated.Status,
            AssignedGroup: updated.AssignedGroup,
            AssignedAgent: updated.AssignedAgent,
            Note: note,
            Timestamp: updated.UpdatedAt),
        MessagingNames.TicketStatusChangedRoutingKey,
        cancellationToken);

    return Results.Ok(updated);
});

// 4b. Endpoint noi bo de Assignment.Worker luu ket qua phan loai & gan nhom/nhan vien
app.MapPatch("/tickets/{id:guid}/assign", (
    Guid id,
    AssignTicketInternalRequest request,
    TicketStore store,
    ILogger<Program> logger) =>
{
    if (string.IsNullOrWhiteSpace(request.AssignedGroup) || string.IsNullOrWhiteSpace(request.AssignedAgent))
    {
        return Results.BadRequest(new ApiError("INVALID_ASSIGNMENT", "Thieu nhom hoac nhan vien xu ly."));
    }

    var existing = store.GetById(id);
    if (existing is null)
    {
        return Results.NotFound(new ApiError("TICKET_NOT_FOUND", $"Khong tim thay yeu cau voi ma {id}."));
    }

    var note = string.IsNullOrWhiteSpace(request.Note)
        ? $"Gan cho {request.AssignedGroup.Trim()} ({request.AssignedAgent.Trim()})"
        : request.Note.Trim();

    var assigned = store.AssignTicket(
        id,
        request.AssignedGroup.Trim(),
        request.AssignedAgent.Trim(),
        note,
        string.IsNullOrWhiteSpace(request.UpdatedBy) ? "Assignment.Worker" : request.UpdatedBy.Trim());

    if (assigned is null)
    {
        return Results.NotFound(new ApiError("TICKET_NOT_FOUND", $"Khong tim thay yeu cau voi ma {id}."));
    }

    logger.LogInformation(
        "Ticket {TicketId} assigned by worker to {Group} ({Agent})",
        id, assigned.AssignedGroup, assigned.AssignedAgent);

    return Results.Ok(assigned);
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

app.Run();

sealed class TicketStore
{
    private readonly Lock _lock = new();
    private readonly List<TicketRecord> _tickets = [];
    private readonly Dictionary<string, Guid> _idempotencyIndex = new(StringComparer.Ordinal);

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

    public TicketDetailDto? GetByIdempotencyKey(string idempotencyKey)
    {
        lock (_lock)
        {
            return _idempotencyIndex.TryGetValue(idempotencyKey, out var ticketId)
                ? _tickets.FirstOrDefault(t => t.Id == ticketId)?.ToDetailDto()
                : null;
        }
    }

    public TicketDetailDto Create(string userId, string title, string content, string priority, string? idempotencyKey = null)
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
            if (!string.IsNullOrWhiteSpace(idempotencyKey))
            {
                if (_idempotencyIndex.TryGetValue(idempotencyKey, out var existingId))
                {
                    var existing = _tickets.FirstOrDefault(t => t.Id == existingId);
                    if (existing is not null)
                    {
                        return existing.ToDetailDto();
                    }
                }
                _idempotencyIndex[idempotencyKey] = ticketId;
            }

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

    public TicketDetailDto? AssignTicket(
        Guid id,
        string assignedGroup,
        string assignedAgent,
        string note,
        string changedBy = "Assignment.Worker")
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
                changedBy,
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
