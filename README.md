# Đề tài 07 — Hệ thống hỗ trợ yêu cầu khách hàng

Dự án bài tập lớn học phần **Phát triển ứng dụng phân tán** (.NET 10, ASP.NET Core Minimal API).

## 1. Kiến trúc hệ thống

```text
+------------------+   REST / GraphQL    +-----------------+    gRPC (HTTP/2)    +-------------------------+
|                  | ------------------> |                 | ------------------> |                         |
|  Support.Client  |                     |   Support.Api   |                     |  Assignment.GrpcService |
|  (Console App)   | <------------------ |  (Minimal API)  | <------------------ |   (gRPC Server .proto)  |
+------------------+   SignalR Realtime  +-----------------+    AssignTicket     +-------------------------+
```

### Các thành phần trong `src/`

1. **`Support.Shared`**: Thư viện dùng chung chứa DTO (`CreateTicketRequest`, `UpdateTicketStatusRequest`, `TicketDto`, `TicketDetailDto`, `TicketHistoryDto`, `ApiError`), trạng thái (`New`, `Assigned`, `InProgress`, `Resolved`), mức ưu tiên (`Low`, `Medium`, `High`, `Urgent`) và thông điệp SignalR (`TicketStatusChangedMessage`).
2. **`Assignment.GrpcService`**: Dịch vụ nội bộ gRPC (`Protos/assignment.proto`), tiếp nhận thông tin ticket mới, phân loại và gán nhóm/nhân viên xử lý theo quy tắc (`Billing-Team`, `IT-Access-Team`, `General-Support`).
3. **`Support.Api`**: API hướng máy khách kết hợp:
   - **RESTful API** (5 endpoints tối thiểu của đề tài)
   - **SignalR Hub** (`/hubs/tickets`) đẩy thông báo thời gian thực theo nhóm `ticket:{id}` và `user:{userId}`
   - **GraphQL** (`POST /graphql`) cho phép máy khách chọn trường dữ liệu cần lấy
   - **gRPC Client** gọi nội bộ sang `Assignment.GrpcService` khi tạo ticket mới (kèm `deadline`, `CancellationToken` và xử lý `RpcException` giúp hệ thống vẫn hoạt động ở trạng thái `New` nếu gRPC service tạm dừng).
4. **`Support.Client`**: Ứng dụng Console kết hợp `HttpClient` (REST + GraphQL) và `HubConnection` (SignalR với `WithAutomaticReconnect()`).

---

## 2. Lộ trình phát triển

Lịch sử commit trong repository phản ánh đúng từng giai đoạn học tập:

1. Khởi tạo solution `SupportSystem.slnx`, tách 2 tiến trình độc lập `Support.Api` và `Support.Client` giao tiếp qua HTTP.
2. Chuẩn hóa RESTful API (`POST /tickets`, `GET /tickets`, `GET /tickets/{id}`, `PATCH /tickets/{id}/status`, `GET /users/{userId}/tickets`), DTOs, validation, mã trạng thái HTTP (`200`, `201`, `400`, `404`), lưu lịch sử thay đổi (`TicketHistory`).
3. Bổ sung SignalR Hub (`/hubs/tickets`), `IHubContext`, nhóm thông báo theo `ticket:{id}` và `user:{userId}`, `WithAutomaticReconnect()` phía client.
4. Bổ sung điểm cuối `POST /graphql` với `SimpleGraphqlExecutor` hỗ trợ chọn trường (`field selection`) theo từng màn hình.
5. Tách dịch vụ phân loại/gán xử lý nội bộ `Assignment.GrpcService` dựa trên hợp đồng `assignment.proto`, tích hợp gRPC client vào `Support.Api`.

---

## 3. API tối thiểu đã triển khai

| Phương thức | Đường dẫn | Mô tả |
|---|---|---|
| `GET` | `/` | Kiểm tra trạng thái `Support.Api` |
| `POST` | `/tickets` | Tạo yêu cầu hỗ trợ mới, gọi gRPC gán nhóm/nhân viên và phát thông báo SignalR |
| `GET` | `/tickets` | Tra cứu danh sách yêu cầu (hỗ trợ `?status=...&priority=...`) |
| `GET` | `/tickets/{id}` | Xem chi tiết yêu cầu kèm lịch sử thay đổi |
| `PATCH` | `/tickets/{id}/status` | Cập nhật trạng thái (`New`, `Assigned`, `InProgress`, `Resolved`) & phát SignalR |
| `GET` | `/users/{userId}/tickets` | Tra cứu danh sách yêu cầu theo người gửi |
| `POST` | `/graphql` | Truy vấn linh hoạt danh sách `tickets` theo trường |
| Hub | `/hubs/tickets` | SignalR Hub (`WatchTicket`, `WatchUser`, sự kiện `TicketStatusChanged`) |

---

## 4. Hướng dẫn cài đặt, build và chạy

### Yêu cầu môi trường
- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) (`dotnet --version` >= `10.0`)

### Build toàn bộ solution
dotnet build SupportSystem.slnx

### Chạy hệ thống (mở 3 cửa sổ terminal)

**Terminal 1 — Chạy gRPC Service (cổng 5101):**
dotnet run --project src/Assignment.GrpcService --urls http://localhost:5101

**Terminal 2 — Chạy Support API (cổng 5000):**
dotnet run --project src/Support.Api --urls http://localhost:5000

*(Địa chỉ gRPC được cấu hình trong `src/Support.Api/appsettings.json` mục `GrpcSettings:AssignmentServiceUrl`, có thể ghi đè qua biến môi trường `GrpcSettings__AssignmentServiceUrl`.)*

**Terminal 3 — Chạy Support Client:**
dotnet run --project src/Support.Client -- http://localhost:5000