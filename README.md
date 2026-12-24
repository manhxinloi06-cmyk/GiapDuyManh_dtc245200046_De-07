# Đề tài 07 — Hệ thống hỗ trợ yêu cầu khách hàng (Giai đoạn Bài 1 – Bài 7)

Dự án bài tập lớn học phần **Phát triển ứng dụng phân tán** (.NET 10, ASP.NET Core Minimal API), được xây dựng tuần tự theo từng giai đoạn bài giảng từ **Bài 1 đến Bài 7**.

> **Lưu ý phạm vi hiện tại:** Dự án đã hoàn thiện luồng kiến trúc hướng sự kiện theo đúng **Bài 7** (HTTP, RESTful API, SignalR, GraphQL, gRPC, RabbitMQ Work Queue + Worker Service, RabbitMQ Topic Exchange Pub/Sub + Notification Service + Idempotency). Các nội dung của Bài 8–9 (nếu có trong chương trình sau) chưa được áp dụng.

---

## 1. Kiến trúc hệ thống (theo Đề tài 07 & Bài 7)

```text
+------------------+   REST / GraphQL    +-----------------+    RabbitMQ Queue     +---------------------+
|                  | ------------------> |                 | --------------------> |                     |
|  Support.Client  |                     |   Support.Api   |  (support.ticket.     |  Assignment.Worker  |
|  (Console App)   |                     |  (Minimal API)  |    assignment)        |   (Queue Consumer)  |
+------------------+                     +-----------------+ <-------------------- +---------------------+
        ▲                                         │          PATCH /tickets/{id}/assign        │
        │                                         │                                            │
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

### Các thành phần trong `src/`

1. **`Support.Shared`**: Thư viện hợp đồng dùng chung:
   - DTO (`CreateTicketRequest`, `UpdateTicketStatusRequest`, `TicketDto`, `TicketDetailDto`, `TicketHistoryDto`, `ApiError`)
   - Trạng thái (`New`, `Assigned`, `InProgress`, `Resolved`) & mức ưu tiên (`Low`, `Medium`, `High`, `Urgent`)
   - Hợp đồng hàng đợi & sự kiện Pub/Sub (`MessagingNames`, `TicketAssignmentJobMessage`, `AssignTicketInternalRequest`, `TicketEvent` với `EventId`, `EventType`, `Version`, `Timestamp`, `TicketStatusChangedMessage`).
2. **`Support.Api`** (cổng `5000`):
   - **RESTful API** (`POST /tickets` trả `202 Accepted`, `GET /tickets`, `GET /tickets/{id}`, `PATCH /tickets/{id}/status`, `GET /users/{userId}/tickets`, `PATCH /tickets/{id}/assign`).
   - **GraphQL** (`POST /graphql`) cho phép máy khách chọn trường dữ liệu.
   - **RabbitMQ Publisher** ([RabbitMqPublisher.cs](src/Support.Api/RabbitMqPublisher.cs)): Đẩy job phân loại vào hàng đợi `support.ticket.assignment` và phát sự kiện `ticket.created`, `ticket.status-changed` lên Topic Exchange `support.ticket.events`.
3. **`Assignment.Worker`** *(Bài 6 + Bài 7)*:
   - Lắng nghe hàng đợi `support.ticket.assignment` (`autoAck: false`), phân loại và gán nhóm/nhân viên (`Billing-Team`, `IT-Access-Team`, `General-Support`).
   - Cập nhật kết quả về `Support.Api` (`PATCH /tickets/{id}/assign`) và phát sự kiện `ticket.assigned` lên Topic Exchange `support.ticket.events` **trước khi** `BasicAckAsync`.
4. **`Notification.Service`** *(Bài 7 — cổng `5200`)*:
   - Chạy `RabbitMqTicketEventSubscriber` (`BackgroundService`) đăng ký hàng đợi bền vững `support.notifications.tickets` bind vào `support.ticket.events` với pattern `ticket.*`.
   - Khử trùng lặp (idempotency) theo `EventId` bằng `ConcurrentDictionary`.
   - Lưu lịch sử thông báo (`GET /notifications/{ticketId}`) và đẩy thông báo thời gian thực qua **SignalR Hub** (`/hubs/tickets`) tới đúng nhóm `ticket:{id}` và `user:{userId}`.
5. **`Assignment.GrpcService`** *(Bài 5 — cổng `5101`)*: Dịch vụ gRPC nội bộ với hợp đồng `Protos/assignment.proto`.
6. **`Support.Client`**: Kết nối REST/GraphQL tới `Support.Api` (`http://localhost:5000`) và kết nối SignalR (`WithAutomaticReconnect()`) tới `Notification.Service` (`http://localhost:5200/hubs/tickets`).

---

## 2. Hướng dẫn cài đặt, build và chạy

### Yêu cầu môi trường
- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- [Docker](https://www.docker.com/) (để chạy RabbitMQ broker) hoặc RabbitMQ cài sẵn tại `localhost:5672`

### Build toàn bộ solution
```powershell
dotnet build SupportSystem.slnx
```

### Chạy hệ thống (5 bước)

**Bước 1 — Khởi động RabbitMQ (AMQP `5672`, Management UI `15672`):**
```powershell
docker run --name support-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

**Bước 2 — Chạy `Support.Api` (cổng `5000`):**
```powershell
dotnet run --project src/Support.Api --urls http://localhost:5000
```

**Bước 3 — Chạy `Notification.Service` (cổng `5200`):**
```powershell
dotnet run --project src/Notification.Service --urls http://localhost:5200
```

**Bước 4 — Chạy `Assignment.Worker`:**
```powershell
dotnet run --project src/Assignment.Worker
```

**Bước 5 — Chạy `Support.Client`:**
```powershell
dotnet run --project src/Support.Client -- http://localhost:5000 http://localhost:5200
```
