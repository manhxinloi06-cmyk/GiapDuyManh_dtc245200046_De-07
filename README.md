# Đề tài 07 — Hệ thống hỗ trợ yêu cầu khách hàng (Giai đoạn Bài 1 – Bài 6)

Dự án bài tập lớn học phần **Phát triển ứng dụng phân tán** (.NET 10, ASP.NET Core Minimal API), được xây dựng tuần tự theo từng giai đoạn bài giảng từ **Bài 1 đến Bài 6**.

> **Lưu ý phạm vi hiện tại:** Dự án đã áp dụng kiến thức đến **Bài 6** (HTTP cơ bản, RESTful API, SignalR, GraphQL, gRPC và xử lý bất đồng bộ với RabbitMQ + Worker Service). Các kiến thức từ Bài 7–9 (Pub/Sub Exchange, Database phân tán, Docker Compose toàn hệ thống...) sẽ được bổ sung khi học đến các chương tiếp theo.

---

## 1. Kiến trúc hệ thống (tính đến Bài 6)

```text
+------------------+   REST / GraphQL    +-----------------+    RabbitMQ Queue    +---------------------+
|                  | ------------------> |                 | -------------------> |                     |
|  Support.Client  |                     |   Support.Api   |   (support.ticket.   |  Assignment.Worker  |
|  (Console App)   | <------------------ |  (Minimal API)  |     assignment)      |   (Queue Consumer)  |
+------------------+   SignalR Realtime  +-----------------+ <------------------- +---------------------+
                                                 ▲             PATCH /tickets/{id}/assign
                                                 |
                                                 └──── (Bài 5) Assignment.GrpcService
```

### Các thành phần trong `src/`

1. **`Support.Shared`**: Thư viện dùng chung chứa DTO (`CreateTicketRequest`, `UpdateTicketStatusRequest`, `TicketDto`, `TicketDetailDto`, `TicketHistoryDto`, `ApiError`), trạng thái (`New`, `Assigned`, `InProgress`, `Resolved`), mức ưu tiên (`Low`, `Medium`, `High`, `Urgent`), thông điệp SignalR (`TicketStatusChangedMessage`) và hợp đồng hàng đợi RabbitMQ (`MessagingNames.TicketAssignmentQueue`, `TicketAssignmentJobMessage`, `AssignTicketInternalRequest`).
2. **`Support.Api`**: API trung tâm hướng máy khách kết hợp:
   - **RESTful API** (`POST /tickets` trả `202 Accepted` sau khi đẩy job vào RabbitMQ; `GET /tickets`, `GET /tickets/{id}`, `PATCH /tickets/{id}/status`, `GET /users/{userId}/tickets`, và `PATCH /tickets/{id}/assign` cho Worker).
   - **RabbitMQ Producer** ([RabbitMqPublisher.cs](src/Support.Api/RabbitMqPublisher.cs)): Gửi `TicketAssignmentJobMessage` bền vững (`Persistent = true`) vào hàng đợi `support.ticket.assignment` (`durable: true`). Nếu RabbitMQ tạm dừng, hệ thống ghi log cảnh báo và vẫn giữ ticket ở trạng thái `New`.
   - **SignalR Hub** (`/hubs/tickets`) đẩy thông báo thời gian thực theo nhóm `ticket:{id}` và `user:{userId}`.
   - **GraphQL** (`POST /graphql`) cho phép máy khách chọn trường dữ liệu cần lấy.
3. **`Assignment.Worker`** *(Bài 6)*: Tiến trình Worker chạy nền độc lập, kết nối RabbitMQ (`AutomaticRecoveryEnabled = true`), lắng nghe hàng đợi `support.ticket.assignment` với `autoAck: false`, phân loại và gán nhóm/nhân viên xử lý (`Billing-Team`, `IT-Access-Team`, `General-Support`), gọi `PATCH /tickets/{id}/assign` về `Support.Api` và xác nhận `BasicAckAsync` (hoặc `BasicNackAsync(..., requeue: true)` nếu `Support.Api` tạm thời chưa phản hồi).
4. **`Assignment.GrpcService`** *(Bài 5)*: Dịch vụ gRPC nội bộ với hợp đồng `Protos/assignment.proto` (được xây dựng ở giai đoạn Bài 5).
5. **`Support.Client`**: Ứng dụng Console kết hợp `HttpClient` (REST + GraphQL) và `HubConnection` (SignalR với `WithAutomaticReconnect()`).

---

## 2. Lộ trình phát triển theo từng giai đoạn bài giảng

1. **Bài 1:** Khởi tạo solution `SupportSystem.slnx`, tách 2 tiến trình độc lập `Support.Api` và `Support.Client` giao tiếp qua HTTP.
2. **Bài 2:** Chuẩn hóa RESTful API (`POST /tickets`, `GET /tickets`, `GET /tickets/{id}`, `PATCH /tickets/{id}/status`, `GET /users/{userId}/tickets`), DTOs, validation, mã trạng thái HTTP, lưu lịch sử thay đổi (`TicketHistory`).
3. **Bài 3:** Bổ sung SignalR Hub (`/hubs/tickets`), `IHubContext`, nhóm thông báo theo `ticket:{id}` và `user:{userId}`, `WithAutomaticReconnect()` phía client.
4. **Bài 4:** Bổ sung điểm cuối `POST /graphql` với `SimpleGraphqlExecutor` hỗ trợ chọn trường (`field selection`).
5. **Bài 5:** Xây dựng dịch vụ gRPC `Assignment.GrpcService` dựa trên hợp đồng `assignment.proto`.
6. **Bài 6:** Tách luồng phân loại/gán xử lý sang bất đồng bộ với **RabbitMQ** và **`Assignment.Worker`** (`202 Accepted`, `durable` queue, `Persistent = true`, `autoAck: false`, `BasicAckAsync`/`BasicNackAsync`, `AutomaticRecoveryEnabled = true`).

---

## 3. Hướng dẫn cài đặt, build và chạy

### Yêu cầu môi trường
- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- [Docker](https://www.docker.com/) (để chạy RabbitMQ broker) hoặc RabbitMQ cài sẵn tại `localhost:5672`

### Build toàn bộ solution
```powershell
dotnet build SupportSystem.slnx
```

### Chạy hệ thống (4 bước)

**Bước 1 — Khởi động RabbitMQ (cổng AMQP `5672`, Management UI `15672`):**
```powershell
docker run --name support-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

**Bước 2 — Chạy Support API (cổng `5000`):**
```powershell
dotnet run --project src/Support.Api --urls http://localhost:5000
```
*(Cấu hình RabbitMQ nằm trong `src/Support.Api/appsettings.json` mục `RabbitMq:HostName`, có thể ghi đè qua biến môi trường `RabbitMq__HostName`.)*

**Bước 3 — Chạy Assignment Worker:**
```powershell
dotnet run --project src/Assignment.Worker
```
*(Có thể mở nhiều terminal chạy nhiều `Assignment.Worker` cùng lúc để quan sát cơ chế cạnh tranh `competing consumers` của RabbitMQ. Hỗ trợ biến môi trường `RabbitMq__HostName` và `SupportApi__BaseUrl`.)*

**Bước 4 — Chạy Support Client:**
```powershell
dotnet run --project src/Support.Client -- http://localhost:5000
```
