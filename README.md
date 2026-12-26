# Đề tài 07 — Hệ thống hỗ trợ yêu cầu khách hàng (Giai đoạn Bài 1 – Bài 8)

Dự án bài tập lớn học phần **Phát triển ứng dụng phân tán** (.NET 10, ASP.NET Core Minimal API), được xây dựng tuần tự theo từng giai đoạn bài giảng từ **Bài 1 đến Bài 8**.

---

## 1. Kiến trúc hệ thống

```text
+------------------+   REST / GraphQL    +-----------------+    RabbitMQ Queue     +---------------------+
|                  | ------------------> |                 | --------------------> |                     |
|  Support.Client  |                     |   Support.Api   |  (support.ticket.     |  Assignment.Worker  |
|  (Console App)   |                     |  (Minimal API)  |    assignment)        |   (Hosted Worker)   |
+------------------+                     +-----------------+ <-------------------- +---------------------+
        ▲                                         │          PATCH /tickets/{id}/assign        │
        │                                         │          (Retry + Exponential Backoff)     │
        │ SignalR                                 ▼                                            ▼
        │ (/hubs/tickets)                +--------------------------------------------------------+
        │                                |   RabbitMQ Topic Exchange: support.ticket.events       |
        │                                |   Routing keys: ticket.created, ticket.assigned,       |
        │                                |                 ticket.status-changed                  |
        │                                +--------------------------------------------------------+
        │                                                        │
        │                                                        ▼ (binding: ticket.*)
+----------------------+                                 +-------------------------------+
| Notification.Service | <------------------------------ | Queue: support.notifications. |
| (SignalR + Sub)      |                                 |        tickets (durable)      |
+----------------------+                                 +-------------------------------+
```

### Các tính năng đã triển khai theo từng giai đoạn
- **Bài 1–2:** RESTful API (`POST /tickets`, `GET /tickets`, `GET /tickets/{id}`, `PATCH /tickets/{id}/status`, `GET /users/{userId}/tickets`), DTOs, validation, mã trạng thái HTTP và lưu lịch sử thay đổi (`TicketHistory`).
- **Bài 3 & 7:** Tách `Notification.Service` làm SignalR Hub (`/hubs/tickets`, nhóm `ticket:{id}` và `user:{userId}`), đăng ký Topic Exchange `support.ticket.events` (pattern `ticket.*`) với cơ chế khử trùng lặp (idempotency) theo `EventId`.
- **Bài 4:** Điểm cuối `POST /graphql` (`SimpleGraphqlExecutor`) hỗ trợ chọn trường dữ liệu linh hoạt.
- **Bài 5:** Dịch vụ gRPC nội bộ `Assignment.GrpcService` với hợp đồng `Protos/assignment.proto`.
- **Bài 6:** Xử lý bất đồng bộ với hàng đợi RabbitMQ `support.ticket.assignment` (`durable: true`, `Persistent = true`, `autoAck: false`, `BasicAckAsync`/`BasicNackAsync`, `202 Accepted`).
- **Bài 8:**
  - **Đóng gói Docker:** Mỗi service .NET có `Dockerfile` nhiều giai đoạn (`sdk:10.0` → `aspnet:10.0`/`runtime:10.0`), đi kèm `.dockerignore` và `docker-compose.yml`.
  - **Giao tiếp qua Docker network & service name:** Cấu hình `RabbitMq__HostName`, `SupportApi__BaseUrl`, `GrpcSettings__AssignmentServiceUrl` qua biến môi trường.
  - **Health Check (`/health`):** Có trên `Support.Api` và `Notification.Service` (và `rabbitmq-diagnostics` trên RabbitMQ).
  - **Idempotency-Key:** `POST /tickets` hỗ trợ header `Idempotency-Key` để tránh tạo trùng lặp khi client retry.
  - **Timeout, Retry & Graceful Shutdown:** `Assignment.Worker` dùng `Microsoft.Extensions.Http.Resilience` (timeout 5s, retry 3 lần với Exponential Backoff + Jitter) và `BackgroundService.StopAsync` khi dừng container.

---

## 2. Hướng dẫn chạy toàn bộ hệ thống bằng Docker Compose (Bài 8)

### Yêu cầu môi trường
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (hoặc Docker Engine + Docker Compose)
- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) (nếu build/chạy trực tiếp bằng `dotnet`)

### Khởi chạy toàn bộ hệ thống
```powershell
# 1. Build và khởi động RabbitMQ + các dịch vụ nền
docker compose up -d --build rabbitmq support-api notification-service assignment-worker assignment-grpc

# 2. Kiểm tra trạng thái container và health
docker compose ps

# 3. Chạy Support.Client để kiểm thử luồng end-to-end
docker compose run --rm support-client
```

### Quan sát & mô phỏng lỗi một phần (Partial Failure)
```powershell
# Xem log realtime của các dịch vụ
docker compose logs -f support-api assignment-worker notification-service

# Kiểm tra Health Check
curl http://localhost:5000/health
curl http://localhost:5200/health

# Mô phỏng dừng Worker: API vẫn nhận POST /tickets (202 Accepted), job được giữ trong RabbitMQ
docker compose stop assignment-worker
docker compose run --rm support-client

# Khởi động lại Worker: job tồn đọng được xử lý và đẩy SignalR tiếp
docker compose start assignment-worker

# Dừng và dọn dẹp container
docker compose down
```

---

## 3. Hướng dẫn chạy thủ công bằng .NET CLI (không qua Docker)

```powershell
# Build toàn bộ solution
dotnet build SupportSystem.slnx

# Terminal 1: RabbitMQ
docker run --name support-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# Terminal 2: Support.Api
dotnet run --project src/Support.Api --urls http://localhost:5000

# Terminal 3: Notification.Service
dotnet run --project src/Notification.Service --urls http://localhost:5200

# Terminal 4: Assignment.Worker
dotnet run --project src/Assignment.Worker

# Terminal 5: Support.Client
dotnet run --project src/Support.Client -- http://localhost:5000 http://localhost:5200
```
