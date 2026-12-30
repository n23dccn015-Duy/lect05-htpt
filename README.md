# Chương 05 · Giao dịch, phục hồi và chịu lỗi

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 05 · Giao thức cam kết hai pha với WAL

Xây dựng một Coordinator và ba Participant dùng TCP. Các nút ghi đồng bộ trạng thái vào Write-Ahead Log trước khi gửi phản hồi. Mô phỏng phiếu từ chối, giao dịch được cam kết và nút khởi động lại sau sự cố. Đối chiếu log mạng với WAL và giải thích trường hợp giao dịch bị chặn.

[Mã nguồn](Lab05/code/) · [Nhật ký chạy](Lab05/logs/run_20261230_174332_877286/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.pdf) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.pdf)

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect05-htpt` và chạy `.\Lab05\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab05/run.bat) trong File Explorer.
3. Khi kịch bản kết thúc, nhấn phím bất kỳ để đóng cửa sổ.

### Giải thích lệnh chạy

`run.bat` gọi `code\main.py` để khởi động một Coordinator và ba Participant trên TCP. Cả bốn tình huống chạy liên tiếp trong cùng phiên để P2 dùng lại nhật ký ghi trước (WAL) khi khởi động lại.

### Chạy trực tiếp bằng Python

```powershell
python -X utf8 -u .\Lab05\code\main.py
```

Cờ `-X utf8` bật chế độ UTF-8 và `-u` hiển thị log ngay khi chương trình ghi ra.

## Tình huống demo

| Dòng trong log | Tình huống | Kết quả cần kiểm tra |
| --- | --- | --- |
| `CASE 1` | P3 bỏ phiếu `VOTE_ABORT` cho giao dịch 101 | Coordinator ghi và gửi `GLOBAL_ABORT`. |
| `CASE 2` | Cả ba nút bỏ phiếu `VOTE_COMMIT` cho giao dịch 102 | Coordinator gửi `GLOBAL_COMMIT` và nhận đủ ACK. |
| `CASE 3` | P2 dừng ở `READY` trong giao dịch 103 | P2 đọc lại WAL, hỏi Coordinator và chuyển sang `COMMIT`. |
| `CASE 4` | Gửi lại quyết định cũ rồi gửi quyết định trái ngược cho 101 và 103 | P2 trả ACK cho quyết định lặp, từ chối quyết định trái ngược. |

## Kết quả chạy

Mỗi lần chạy tạo một thư mục `Lab05/logs/run_…`. Đối chiếu `P2.wal` với `COORD.wal` để thấy P2 đã ghi phiếu trước khi phục hồi quyết định. Nếu Coordinator chưa trả lời và P2 chưa biết kết quả, P2 giữ trạng thái `READY`. [Bốn tệp WAL và log của lần chạy trong ảnh](Lab05/logs/run_20261230_174332_877286/) có tổng cộng 24 bản ghi WAL.

## Ảnh chụp màn hình

![Bỏ phiếu và quyết định giao dịch](screenshots/demo-1.png)

![Khôi phục P2 từ WAL](screenshots/demo-2.png)
