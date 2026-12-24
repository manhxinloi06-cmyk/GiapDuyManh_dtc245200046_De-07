namespace Support.Shared.Contracts;

public static class TicketStatuses
{
    public const string New = "New";
    public const string Assigned = "Assigned";
    public const string InProgress = "InProgress";
    public const string Resolved = "Resolved";

    public static readonly string[] All = [New, Assigned, InProgress, Resolved];

    public static bool IsValid(string? status) =>
        !string.IsNullOrWhiteSpace(status) &&
        All.Contains(status, StringComparer.OrdinalIgnoreCase);

    public static string Normalize(string status) =>
        All.First(s => s.Equals(status, StringComparison.OrdinalIgnoreCase));
}

public static class TicketPriorities
{
    public const string Low = "Low";
    public const string Medium = "Medium";
    public const string High = "High";
    public const string Urgent = "Urgent";

    public static readonly string[] All = [Low, Medium, High, Urgent];

    public static bool IsValid(string? priority) =>
        !string.IsNullOrWhiteSpace(priority) &&
        All.Contains(priority, StringComparer.OrdinalIgnoreCase);

    public static string Normalize(string priority) =>
        All.First(p => p.Equals(priority, StringComparison.OrdinalIgnoreCase));
}

public sealed record CreateTicketRequest(
    string UserId,
    string Title,
    string Content,
    string? Priority);

public sealed record UpdateTicketStatusRequest(
    string Status,
    string? UpdatedBy,
    string? Note);

public sealed record TicketDto(
    Guid Id,
    string UserId,
    string Title,
    string Content,
    string Priority,
    string Status,
    string? AssignedGroup,
    string? AssignedAgent,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

public sealed record TicketHistoryDto(
    Guid Id,
    Guid TicketId,
    string OldStatus,
    string NewStatus,
    string? AssignedGroup,
    string? AssignedAgent,
    string ChangedBy,
    string Note,
    DateTimeOffset ChangedAt);

public sealed record TicketDetailDto(
    Guid Id,
    string UserId,
    string Title,
    string Content,
    string Priority,
    string Status,
    string? AssignedGroup,
    string? AssignedAgent,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    IReadOnlyList<TicketHistoryDto> History);

public sealed record ApiError(string Code, string Message);

public sealed record TicketStatusChangedMessage(
    Guid TicketId,
    string UserId,
    string OldStatus,
    string NewStatus,
    string? AssignedGroup,
    string? AssignedAgent,
    string Note,
    DateTimeOffset UpdatedAt);

public static class MessagingNames
{
    public const string TicketAssignmentQueue = "support.ticket.assignment";
    public const string TicketEventsExchange = "support.ticket.events";
    public const string TicketAssignedRoutingKey = "ticket.assigned";
    public const string TicketStatusChangedRoutingKey = "ticket.status-changed";
    public const string TicketAllEventsPattern = "ticket.*";
    public const string NotificationQueue = "support.notifications.tickets";
}

public sealed record TicketEvent(
    string EventId,
    string EventType,
    string Version,
    Guid TicketId,
    string UserId,
    string OldStatus,
    string NewStatus,
    string? AssignedGroup,
    string? AssignedAgent,
    string Note,
    DateTimeOffset Timestamp);

public sealed record TicketAssignmentJobMessage(
    Guid TicketId,
    string UserId,
    string Title,
    string Content,
    string Priority,
    DateTimeOffset CreatedAt);

public sealed record AssignTicketInternalRequest(
    string AssignedGroup,
    string AssignedAgent,
    string? UpdatedBy,
    string? Note);
