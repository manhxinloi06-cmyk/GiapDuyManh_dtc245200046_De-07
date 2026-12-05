using Assignment.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<AssignmentGrpcService>();
app.MapGet("/", () => "Assignment.GrpcService is running. Use a gRPC client to call support.assignment.AssignmentService.");

app.Run();
