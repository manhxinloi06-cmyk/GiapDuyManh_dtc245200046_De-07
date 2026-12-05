using System.Text.RegularExpressions;
using Support.Shared.Contracts;

namespace Support.Api;

public sealed record GraphqlRequest(string Query);

public sealed record GraphqlResponse(
    Dictionary<string, object?>? Data,
    string[]? Errors)
{
    public bool HasErrors => Errors is { Length: > 0 };

    public static GraphqlResponse FromData(Dictionary<string, object?> data) =>
        new(data, null);

    public static GraphqlResponse FromError(string message) =>
        new(null, [message]);
}

public sealed class SimpleGraphqlExecutor
{
    private static readonly string[] SupportedTicketFields =
    [
        "id",
        "userId",
        "title",
        "content",
        "priority",
        "status",
        "assignedGroup",
        "assignedAgent",
        "createdAt",
        "updatedAt",
        "historyCount"
    ];

    public GraphqlResponse Execute(string? query, IReadOnlyList<TicketDetailDto> tickets)
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return GraphqlResponse.FromError("Truy van GraphQL khong duoc rong.");
        }

        var requestedFields = ParseTicketFields(query);
        if (requestedFields.Count == 0)
        {
            return GraphqlResponse.FromError("Truy van can co dang: query { tickets { id title status } }.");
        }

        var unsupported = requestedFields
            .Except(SupportedTicketFields, StringComparer.Ordinal)
            .ToArray();

        if (unsupported.Length > 0)
        {
            return GraphqlResponse.FromError(
                $"Truong khong ho tro: {string.Join(", ", unsupported)}. Cac truong ho tro: {string.Join(", ", SupportedTicketFields)}");
        }

        var shaped = tickets
            .Select(t => ShapeTicket(t, requestedFields))
            .ToArray();

        return GraphqlResponse.FromData(new Dictionary<string, object?>
        {
            ["tickets"] = shaped
        });
    }

    private static IReadOnlyList<string> ParseTicketFields(string query)
    {
        var normalized = Regex.Replace(query, @"\s+", " ");
        var match = Regex.Match(
            normalized,
            @"tickets\s*\{\s*(?<fields>[A-Za-z\s]+?)\s*\}",
            RegexOptions.IgnoreCase);

        if (!match.Success)
        {
            return [];
        }

        return match.Groups["fields"].Value
            .Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
    }

    private static Dictionary<string, object?> ShapeTicket(
        TicketDetailDto ticket,
        IReadOnlyList<string> requestedFields)
    {
        var shaped = new Dictionary<string, object?>();
        foreach (var field in requestedFields)
        {
            shaped[field] = field switch
            {
                "id" => ticket.Id,
                "userId" => ticket.UserId,
                "title" => ticket.Title,
                "content" => ticket.Content,
                "priority" => ticket.Priority,
                "status" => ticket.Status,
                "assignedGroup" => ticket.AssignedGroup,
                "assignedAgent" => ticket.AssignedAgent,
                "createdAt" => ticket.CreatedAt,
                "updatedAt" => ticket.UpdatedAt,
                "historyCount" => ticket.History.Count,
                _ => null
            };
        }
        return shaped;
    }
}
