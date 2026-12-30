# Chương 05 · Giao dịch, phục hồi và chịu lỗi

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 05 · Giao thức cam kết hai pha với WAL

Xây dựng một Coordinator và ba Participant dùng TCP. Các nút ghi đồng bộ trạng thái vào Write-Ahead Log trước khi gửi phản hồi. Mô phỏng phiếu từ chối, giao dịch được cam kết và nút khởi động lại sau sự cố. Đối chiếu log mạng với WAL và giải thích trường hợp giao dịch bị chặn.

[Mã nguồn](Lab05/code/) · [Nhật ký chạy](Lab05/logs/run_20261230_174332_877286/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.docx) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.docx)

<details>
<summary>Đề bài gốc và tiêu chí chấm · Nhóm 2, dòng 6 trong bảng giao bài</summary>

**Two-Phase Commit (2PC) Simulator**<br>
Python, Java, or Go (Sockets + WAL)

1 Coordinator + 3 Participant socket servers with synchronous Write-Ahead Logging (WAL) and abort/reboot recovery.

Coordinator & participant code, WAL log files, failure injection trace, design report.

- 2PC Protocol & State Machines (40%): Correct VOTE_REQUEST, GLOBAL_COMMIT, and GLOBAL_ABORT state transitions.
- Stable Storage Write-Ahead Logging (30%): Synchronous append of state transitions to local WAL files before sending.
- Failure Injection & Log Recovery Test (20%): Simulates participant VOTE_ABORT and crash/reboot WAL recovery.
- Design Report & Documentation (10%): Well-structured documentation explaining blocking limits and recovery.

</details>

Nội dung thực hành theo tài liệu Lecture 05, trang 53–54 của tệp PDF.

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect05-htpt` và chạy `.\Lab05\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab05/run.bat) trong File Explorer.
3. Đọc kết quả trong cửa sổ lệnh. Khi kịch bản hoàn tất, nhấn phím bất kỳ để đóng cửa sổ.

Để chạy trực tiếp từ `lect05-htpt`, dùng lệnh sau.

```powershell
python -X utf8 -u .\Lab05\code\main.py
```

## Kết quả chạy

| Giao dịch | Tình huống | Quyết định |
| --- | --- | --- |
| 101 | P3 trả `VOTE_ABORT` | `GLOBAL_ABORT` |
| 102 | Cả ba nút trả `VOTE_COMMIT` | `GLOBAL_COMMIT` |
| 103 | P2 dừng ở `READY`, đọc lại WAL và hỏi Coordinator | `GLOBAL_COMMIT` |

P2 xác nhận quyết định lặp lại và từ chối quyết định trái ngược. Nếu Coordinator chưa trả lời và P2 chưa biết kết quả, P2 giữ trạng thái `READY`. Mỗi lần chạy tạo một thư mục `Lab05/logs/run_…` riêng. [Bốn tệp WAL và log của lần chạy trong ảnh](Lab05/logs/run_20261230_174332_877286/) có tổng cộng 24 bản ghi WAL.

## Ảnh chụp màn hình

![Bỏ phiếu và quyết định giao dịch](screenshots/demo-1.png)

![Khôi phục P2 từ WAL](screenshots/demo-2.png)
