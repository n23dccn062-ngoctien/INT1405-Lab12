# Lab 12 · Hệ thống tệp phân tán (NFS và HDFS)

| Thông tin | Nội dung |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 Hệ thống Phân tán |
| Nhóm học phần | Nhóm 2 |
| Sinh viên | Trần Ngọc Tiến |
| MSSV | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email | n23dccn062@student.ptithcm.edu.vn |
| Giảng viên | Lê Hà Thanh |

**[Bài làm câu hỏi cuối Lecture 12 (PDF)](Cau_hoi_lecture12.pdf)**

## 1. Đề bài chương 12

Lecture 12, slide 38–39 (*Distributed File System Simulator*). Xây dựng mô phỏng hệ thống tệp phân tán chạy qua socket gồm 1 máy chủ quản lý VFS/Metadata và 3 client (`CLIENT_1`, `CLIENT_2`, `CLIENT_3`) với các phần chính:

1. Sinh File Handle mờ (*opaque file handle*) và bảng tra cứu đường dẫn VFS.
2. Cài đặt bộ nhớ đệm phía client theo mô hình Close-to-Open kết hợp kiểm tra `mtime` theo thời gian sống TTL.
3. Chia tệp thành các chunk lưu nhân bản 2 lần (2x) trên các thư mục DataNode giả lập và tự nhân bản lại khi có DataNode hỏng.
4. In toàn bộ nhật ký gọi RPC giữa client và server ra màn hình.

## 2. Cài đặt và chạy thử

Cài [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chỉ dùng thư viện chuẩn (`socket`, `socketserver`, `threading`, `json`, `zlib`, `hashlib`, `tempfile`).

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab12.git
cd INT1405-Lab12
```

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

## 3. Kiến trúc máy chủ và 3 client qua TCP

```mermaid
flowchart LR
    C1["CLIENT_1"] -->|"TCP RPC: LOOKUP, OPEN, READ"| S["VFS & HDFS Master<br/>FileHandles, mtime, Chunks"]
    C2["CLIENT_2"] -->|"TCP RPC: WRITE, CLOSE"| S
    C3["CLIENT_3"] -->|"TCP RPC: LOOKUP, WRITE"| S
    S -->|"2x Chunk Storage"| D1["DataNode_1"]
    S -->|"2x Chunk Storage"| D2["DataNode_2 (Failed)"]
    S -->|"Re-replicate 2x"| D3["DataNode_3"]
```

- [dfs_rpc.py](dfs_rpc.py): Phần khung RPC qua TCP (`ThreadingRPCServer`, đóng gói 4 byte độ dài kèm JSON UTF-8) để 3 client gọi đồng thời lên server trên cổng trống.
- [dfs_server.py](dfs_server.py): `DFSMetadataServer` giữ bảng `vfs_table` ánh xạ đường dẫn sang handle dạng `0x...` (tính từ volume ID, inode và generation). Nội dung tệp được cắt thành từng chunk 16 byte, tính mã kiểm tra `CRC-32` và ghi thành file `chunk_<id>.bin` thật vào 2 trong 3 thư mục `DataNode_1`, `DataNode_2`, `DataNode_3`.
- [dfs_client.py](dfs_client.py): `DFSClient` lưu bản sao tệp đọc về kèm thời điểm cache và `mtime`. Trong thời gian TTL, lệnh `read()` đọc thẳng từ bộ nhớ đệm cục bộ; khi hết TTL, client gọi `getattr` lên server đối chiếu lại `mtime`. Nếu `mtime` đổi, client hủy bản đệm cũ và tải dữ liệu mới. Khi ghi theo Close-to-Open, dữ liệu mới giữ tạm ở `write_local` và chỉ đẩy lên server khi gọi `close_file`.

## 4. Nhận xét về Close-to-Open TTL và phục hồi 2x

Khi client đọc lặp lại trong khoảng TTL, việc không phải gửi `READ` hay `GETATTR` lên server giúp giảm hẳn lượng gói tin qua mạng. Nhược điểm là nếu một client khác vừa sửa và đóng tệp trong lúc TTL của client đọc vẫn còn hiệu lực, client đọc vẫn tạm thời thấy bản cũ cho đến khi TTL hết hạn và kích hoạt kiểm tra `mtime`.

Ở phần lưu trữ chunk, khi `DataNode_2` gặp sự cố (thư mục lưu trữ bị xóa), hàm `fail_datanode` tự tìm các chunk bị giảm xuống còn 1 bản sao rồi sao chép bù sang `DataNode_1` hoặc `DataNode_3` để khôi phục lại mức nhân bản 2x, nhờ vậy client vẫn ghép và đọc lại toàn bộ tệp nguyên vẹn.

## 5. Kết quả chạy thử

Trong [demo.py](demo.py), em thử nghiệm cả phần NFS và HDFS qua TCP socket (bản ghi đầy đủ ở [demo_trace.txt](results/demo_trace.txt)):

1. **NFS File Handle và Close-to-Open TTL:** `CLIENT_1` tra `/docs/file.txt` nhận handle `0x9B4E3F`, mở tệp ở `mtime=17000050` và đọc trúng cache trong lúc TTL còn hạn. Tiếp đó `CLIENT_2` sửa nội dung và gọi `CLOSE` đẩy `mtime` lên `17000100`. Sau khi chờ qua 0,2 giây hết TTL, `CLIENT_1` gọi `READ` thì phát hiện `17000100 != 17000050`, tự hủy cache và đọc được `'Updated by CLIENT_2'`.

![Trace NFS File Handle và Close-to-Open TTL](screenshots/01_nfs_close_to_open.png)

2. **HDFS cắt chunk và phục hồi khi mất DataNode_2:** `CLIENT_3` ghi tệp `/data/report.log`, server chia thành 3 chunk `106`, `107`, `108` lưu 2x trên 3 DataNode. Khi đánh sập `DataNode_2`, Master tự nhân bản bù 4 chunk bị ảnh hưởng (`103`, `104`, `106`, `107`) để khôi phục 2x và `CLIENT_1` đọc lại nguyên vẹn chuỗi dữ liệu ban đầu.

![Trace HDFS cắt chunk và phục hồi DataNode](screenshots/02_hdfs_replication_recovery.png)

## 6. Kiểm thử và phạm vi mô phỏng

Em viết [5 kiểm thử](test_lab12.py) kiểm tra tạo File Handle và tra cứu VFS, giữ đệm trước khi `CLOSE`, hết hạn TTL dùng `FakeClock` để không phụ thuộc đồng hồ hệ thống, kiểm tra file chunk ghi thật trên đĩa 2x, và kiểm tra lỗi khi số DataNode sống giảm xuống dưới 2. Tất cả đều đạt ([unit_tests.txt](results/unit_tests.txt) · [Workflow macOS](.github/workflows/macos.yml)).

![Kết quả kiểm thử](screenshots/03_unit_tests.png)

Kích thước chunk được đặt nhỏ (16 byte) để dễ quan sát quá trình chia cắt chuỗi trên console, còn thư mục các DataNode tạo tạm bằng `TemporaryDirectory` nên sẽ tự dọn sạch sau khi đóng server.
