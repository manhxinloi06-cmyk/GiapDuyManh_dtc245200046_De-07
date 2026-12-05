using Grpc.Core;
using SupportSystem.Grpc;

namespace Assignment.GrpcService.Services;

public sealed class AssignmentGrpcService(ILogger<AssignmentGrpcService> logger)
    : AssignmentService.AssignmentServiceBase
{
    public override Task<AssignTicketReply> AssignTicket(
        AssignTicketRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.TicketId) || string.IsNullOrWhiteSpace(request.Title))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "TicketId va Title khong duoc de trong."));
        }

        var text = $"{request.Title} {request.Content}".ToLowerInvariant();
        var isHighPriority = request.Priority.Equals("Urgent", StringComparison.OrdinalIgnoreCase)
            || request.Priority.Equals("High", StringComparison.OrdinalIgnoreCase);

        var (group, agent) = ClassifyAndAssign(text, isHighPriority);
        var note = $"Tu dong phan loai qua gRPC: gan cho {group} ({agent})";

        logger.LogInformation(
            "Assigned ticket {TicketId} (Priority={Priority}) -> Group={Group}, Agent={Agent}",
            request.TicketId, request.Priority, group, agent);

        return Task.FromResult(new AssignTicketReply
        {
            TicketId = request.TicketId,
            AssignedGroup = group,
            AssignedAgent = agent,
            Note = note
        });
    }

    private static (string Group, string Agent) ClassifyAndAssign(string text, bool isHighPriority)
    {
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
