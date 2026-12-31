# Lab 12 · Distributed File Systems — NFS / HDFS Simulator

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

**Lecture 12: Distributed File Systems** (slide 38–39, *Practical Programming Lab: Distributed File System Simulator*). Xây dựng mô phỏng hệ thống tệp phân tán dựa trên TCP socket gồm 1 máy chủ **VFS / Metadata Server** và **3 Client** (`CLIENT_1`, `CLIENT_2`, `CLIENT_3`) tích hợp đồng thời cơ chế của **NFS** và **HDFS**:

1. **NFS File Handle & VFS Lookup:** Sinh *opaque file handle* (dựa trên volume ID, inode, generation) và bảng tra cứu đường dẫn VFS.
2. **Close-to-Open Caching & TTL Validation:** Bộ nhớ đệm tại client với thời gian sống TTL kiểm tra `mtime`; tự động hủy cache cũ khi `mtime` trên server thay đổi, chỉ đẩy dữ liệu sửa đổi lên server khi đóng file (`CLOSE`).
3. **HDFS Chunk Slicing & 2x Replication Recovery:** Chia tệp thành các chunk lưu nhân bản 2x trên các thư mục `DataNode_1`, `DataNode_2`, `DataNode_3` kèm kiểm tra toàn vẹn CRC-32; tự động tái nhân bản khi có DataNode gặp sự cố.
4. Ghi nhận nhật ký tương tác RPC giữa client và server ra màn hình console.

## 2. Cài đặt và chạy chương trình

Cài [Python 3](https://www.python.org/downloads/) phiên bản 3.10 trở lên. Chương trình chỉ dùng thư viện chuẩn (`socket`, `socketserver`, `threading`, `json`, `zlib`, `hashlib`, `tempfile`).

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab12.git
cd INT1405-Lab12
```

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

## 3. Kiến trúc hệ thống (Socket RPC + VFS + HDFS)

```mermaid
flowchart LR
    C1["CLIENT_1"] -->|"TCP RPC: LOOKUP, OPEN, READ"| S["VFS & HDFS Master<br/>FileHandles, mtime, Chunks"]
    C2["CLIENT_2"] -->|"TCP RPC: WRITE, CLOSE"| S
    C3["CLIENT_3"] -->|"TCP RPC: LOOKUP, WRITE"| S
    S -->|"2x Chunk Storage"| D1["DataNode_1"]
    S -->|"2x Chunk Storage"| D2["DataNode_2 (Failed)"]
    S -->|"Re-replicate 2x"| D3["DataNode_3"]
```

- [dfs_rpc.py](dfs_rpc.py): Lớp giao tiếp RPC qua TCP socket (`ThreadingRPCServer`, 4-byte length prefix + JSON UTF-8), xử lý đồng thời nhiều client.
- [dfs_server.py](dfs_server.py): `DFSMetadataServer` quản lý `vfs_table`, `inodes` (`0x...` opaque handle), đồng hồ `mtime`, chia chunk (mặc định 16 byte trong demo), tính `CRC-32` và lưu file `chunk_<id>.bin` vào 3 thư mục DataNode trên đĩa. Khi `fail_datanode()` được gọi, server xóa dữ liệu node hỏng và sao chép lại các chunk thiếu sang DataNode khỏe mạnh để khôi phục mức nhân bản 2x.
- [dfs_client.py](dfs_client.py): `DFSClient` triển khai bộ đệm cục bộ theo mô hình **Close-to-Open** (`open_file`, `read`, `write_local`, `close_file`). Trong thời gian TTL, `read()` trả ngay từ cache; khi TTL hết hạn, client gọi RPC `getattr` để đối chiếu `mtime` và chỉ tải lại dữ liệu khi `mtime` đổi.

## 4. Báo cáo thiết kế (Design Report)

- **NFS Opaque File Handle & Stateless Lookup:** Client dùng `LOOKUP(path)` một lần để nhận `FileHandle` (ví dụ `0x9B4E3F`), sau đó mọi thao tác `GETATTR`, `READ`, `WRITE` đều truyền trực tiếp `handle`, không phụ thuộc đường dẫn tên tệp.
- **Đánh đổi của Close-to-Open + TTL:** Giảm đáng kể số lượng RPC đọc lặp lại nhờ phục vụ từ cache cục bộ trong khoảng TTL. Nếu có client khác sửa và `CLOSE` trong lúc TTL chưa hết, dữ liệu cũ tạm thời vẫn tồn tại tối đa đến hết cửa sổ TTL; ngay khi TTL hết, kiểm tra `mtime` phát hiện sai lệch và hủy cache ngay lập tức.
- **HDFS 2x Replication & Tự phục hồi:** Chia nhỏ tệp thành các chunk độc lập cho phép phân tán lưu trữ trên nhiều DataNode. Khi `DataNode_2` sập, `HDFS_MASTER` định vị các chunk chỉ còn 1 bản sao (trên `DataNode_1` hoặc `DataNode_3`) và nhân bản bù sang node còn lại để khôi phục 2x replication mà không gián đoạn thao tác đọc của client.

## 5. Kết quả thực nghiệm và ảnh chụp màn hình

[demo.py](demo.py) chạy 2 kịch bản (log đầy đủ tại [demo_trace.txt](results/demo_trace.txt)):

1. **NFS File Handle, Close-to-Open & TTL Validation:** `CLIENT_1` lấy handle `0x9B4E3F` cho `/docs/file.txt`, mở và cache ở `mtime=17000050`; `CLIENT_2` sửa cục bộ rồi `CLOSE` đẩy lên `mtime=17000100`; sau khi hết TTL, `CLIENT_1` kiểm tra lại `mtime`, hủy cache cũ và đọc đúng `'Updated by CLIENT_2'`.

![Trace NFS File Handle và Close-to-Open TTL](screenshots/01_nfs_close_to_open.png)

2. **HDFS Chunk Slicing & 2x Failure Recovery:** `CLIENT_3` ghi `/data/report.log` được cắt thành 3 chunk (`106`, `107`, `108`) nhân bản 2x. Khi tắt `DataNode_2`, Master tự động tái nhân bản toàn bộ 4 chunk bị ảnh hưởng (`103`, `104`, `106`, `107`) sang `DataNode_1`/`DataNode_3` và `CLIENT_1` đọc lại toàn vẹn chuỗi dữ liệu.

![Trace HDFS 2x Replication và Failure Recovery](screenshots/02_hdfs_replication_recovery.png)

## 6. Kiểm thử

[5 unit tests](test_lab12.py) kiểm tra đầy đủ: tạo opaque file handle & VFS lookup, cơ chế buffering trước khi `CLOSE`, hết hạn TTL & hủy cache (dùng `FakeClock` xác định), chia chunk + lưu file thật trên đĩa 2x, và khôi phục dữ liệu + checksum khi DataNode sập. Tất cả đều PASS ([unit_tests.txt](results/unit_tests.txt) · [Workflow macOS](.github/workflows/macos.yml)).

![Kết quả unit tests](screenshots/03_unit_tests.png)

## 7. Đối chiếu Rubric chấm điểm

| Tiêu chí Rubric | Trọng số | Phần cài đặt tương ứng |
|---|---:|---|
| NFS File Handle & RPC VFS Lookup Implementation | 30% | `DFSMetadataServer._make_handle`, `lookup`, `vfs_table` trong [dfs_server.py](dfs_server.py) |
| Close-to-Open Caching & TTL Attribute Validation | 30% | `DFSClient.read`, `write_local`, `close_file` trong [dfs_client.py](dfs_client.py) |
| HDFS Chunk Slicing & Replication Recovery | 25% | `_store_chunks`, `fail_datanode`, CRC-32 check trong [dfs_server.py](dfs_server.py) |
| Code Quality, Documentation & Design Report | 15% | Kiến trúc socket RPC sạch sẽ ([dfs_rpc.py](dfs_rpc.py)), [demo_trace.txt](results/demo_trace.txt), [README.md](README.md) |
