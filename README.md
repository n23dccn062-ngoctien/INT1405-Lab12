# BÀI TẬP 12 – DISTRIBUTED FILE SYSTEM SIMULATOR (NFS / HDFS)

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán (Nhóm 2) |
| Giảng viên hướng dẫn | Lê Hà Thanh |
| Họ và tên | Trần Ngọc Tiến |
| Mã sinh viên | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email trường | n23dccn062@student.ptithcm.edu.vn |

**[Bài làm câu hỏi cuối Lecture 12 (PDF)](Cau_hoi_lecture12.pdf)**

## 2. Mô tả bài tập

### Đề bài gốc

> Lecture 12, slide 38–39, *Practical Programming Lab: Distributed File System (NFS/HDFS) Simulator*
>
> Architecture & Core Technical Task:
> Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.
>
> Key Deliverables:
> - Server & client source code.
> - RPC interaction console trace.
> - Design report.
>
> 1. Cài đặt sinh File Handle mờ (*opaque file handle*) và bảng tra cứu đường dẫn VFS.
> 2. Cài đặt bộ nhớ đệm phía client theo mô hình Close-to-Open với kiểm tra `mtime` theo TTL.
> 3. Cài đặt chia cắt chunk HDFS nhân bản 2 lần (2x) trên các thư mục DataNode giả lập và tự phục hồi khi một DataNode gặp sự cố.
> 4. Ghi nhật ký các tương tác RPC giữa 3 client và server ra màn hình console.

### Diễn giải và mục tiêu

Bài thực hành kết hợp hai mô hình lưu trữ tệp phân tán tiêu biểu qua TCP socket: tầng định danh và bộ nhớ đệm theo kiểu **NFS** (dùng handle mờ, lưu đệm ở client theo `mtime` TTL và đẩy thay đổi khi đóng tệp) cùng tầng lưu trữ khối dữ liệu theo kiểu **HDFS** (cắt tệp thành nhiều chunk độc lập lưu nhân bản 2 lần kèm kiểm tra `CRC-32` trên 3 thư mục DataNode). Mục tiêu là quan sát vòng đời hủy cache khi hết TTL và khả năng tự tái nhân bản giữ toàn vẹn dữ liệu khi mất một DataNode.

## 3. Cơ sở lý thuyết

| Khái niệm | Vai trò trong bài |
|---|---|
| Opaque File Handle & VFS Lookup | Server ánh xạ đường dẫn `/docs/file.txt` sang handle dạng `0x...` tạo từ `volume_id`, `inode`, `generation`; các RPC thao tác tệp sau đó dùng trực tiếp handle này. |
| Attribute TTL Validation | Client lưu bản sao tệp kèm `mtime` và thời điểm đọc. Khi hết TTL, client gửi `GETATTR` kiểm tra lại `mtime` trước khi dùng tiếp cache. |
| Close-to-Open Consistency | Thay đổi được giữ cục bộ ở client (`write_local`) và chỉ đẩy về server khi đóng tệp (`close_file`), tạo ra `mtime` mới cho các client khác kiểm tra khi mở hoặc hết TTL. |
| HDFS Chunk Slicing & 2x Replication | Tệp được cắt thành nhiều chunk lưu trên 2 trong 3 thư mục `DataNode_1..3` thật trên đĩa, kèm checksum `CRC-32` cho từng chunk. |
| Under-Replication Recovery | Khi một DataNode bị xóa/mất kết nối, Master tìm các chunk chỉ còn 1 bản sao và nhân bản bù sang DataNode sống còn lại để khôi phục mức 2x. |

## 4. Thiết kế kiến trúc hệ thống

### Sơ đồ kiến trúc

```mermaid
flowchart LR
    C1["CLIENT_1"] -->|"TCP RPC: LOOKUP, OPEN, READ"| S["VFS & HDFS Master<br/>FileHandles, mtime, Chunks"]
    C2["CLIENT_2"] -->|"TCP RPC: WRITE, CLOSE"| S
    C3["CLIENT_3"] -->|"TCP RPC: LOOKUP, WRITE"| S
    S -->|"2x Chunk Storage"| D1["DataNode_1"]
    S -->|"2x Chunk Storage"| D2["DataNode_2 (Failed)"]
    S -->|"Re-replicate 2x"| D3["DataNode_3"]
```

### Trình tự Close-to-Open TTL và phục hồi DataNode

```mermaid
sequenceDiagram
    participant C1 as CLIENT_1
    participant C2 as CLIENT_2
    participant S as VFS / HDFS Master
    C1->>S: LOOKUP /docs/file.txt
    S-->>C1: FileHandle 0x9B4E3F
    C1->>S: OPEN -> READ
    S-->>C1: "Initial v1" (mtime=17000050)
    C2->>S: WRITE + CLOSE ("Updated by CLIENT_2")
    S-->>C2: mtime=17000100, chunks=[103, 104]
    Note over C1: Chờ hết TTL (0.2s)
    C1->>S: GETATTR (0x9B4E3F)
    S-->>C1: mtime=17000100 != 17000050 -> Hủy cache
    C1->>S: READ -> Tải bản mới "Updated by CLIENT_2"
```

| Thành phần | Mã nguồn | Trách nhiệm |
|---|---|---|
| Giao thức RPC qua TCP | `dfs_rpc.py` (`RPCEndpoint`, `ThreadingRPCServer`, `call`) | Đóng gói khung 4 byte độ dài + JSON UTF-8, phục vụ đa luồng cho 3 client kết nối đồng thời. |
| Máy chủ VFS & HDFS Master | `dfs_server.py` (`DFSMetadataServer`) | Quản lý `vfs_table`, `inodes`, cắt chunk 16 byte, ghi `chunk_<id>.bin` vào `DataNode_1..3`, dọn chunk cũ khi ghi đè và xử lý `fail_datanode`. |
| Client NFS/HDFS | `dfs_client.py` (`DFSClient`, `CachedEntry`) | Thực hiện `lookup`, `open_file`, `read` (kiểm tra TTL & `mtime`), `write_local`, `close_file` và `write_and_close`. |
| Kịch bản và kiểm thử | `demo.py`, `test_lab12.py` | Chạy kịch bản kết hợp 3 client + sự cố `DataNode_2` và 9 bộ kiểm thử tự động. |

## 5. Thiết kế giao thức và đánh đổi lưu trữ

Mỗi lời gọi RPC dùng cấu trúc JSON `{"method": ..., "params": {...}}` bọc trong khung 4 byte big-endian (tối đa 1 MiB) qua TCP:

- **`lookup(path, create)`:** Trả về handle mờ `0x...` (6 ký tự hex viết hoa lấy từ SHA-256 của `volume_id:inode:generation`), `mtime`, `size` và danh sách `chunk_ids`. Nếu mã đã được cấp, server tăng `generation` rồi thử lại.
- **`getattr(handle)` & `read(handle)`:** `getattr` trả về metadata nhẹ để client đối chiếu `mtime` khi hết TTL mà không phải truyền lại nội dung; `read` ghép lần lượt từng chunk từ các DataNode đang sống sau khi kiểm tra khớp `CRC-32`.
- **`write(handle, data)`:** Cắt dữ liệu UTF-8 theo `chunk_size` (mặc định 16 byte trong mô phỏng), lưu 2 bản sao mỗi chunk vào 2 DataNode còn sống (xoay vòng chỉ số để phân tán đều), tăng `mtime` và xóa các chunk cũ bị ghi đè.

**Đánh đổi thiết kế:** Việc giữ cache theo TTL giúp các lần đọc lặp lại trong cửa sổ TTL không cần gửi RPC lên server, nhưng tạo ra một khoảng trễ tối đa bằng TTL trước khi client phát hiện thay đổi do client khác vừa đóng tệp. Ở tầng HDFS, lưu 2 bản sao nhân đôi dung lượng tiêu thụ trên đĩa nhưng giúp chịu được 1 DataNode sập hoàn toàn mà không mất dữ liệu.

## 6. Công nghệ sử dụng

- **Python 3.10+ (thư viện chuẩn):** `multiprocessing`, `concurrent.futures`, `socket`, `socketserver`, `threading`, `json`, `hashlib`, `zlib`, `tempfile`, `time`, `unittest`.
- **GitHub Actions:** Chạy demo và unittest với Python 3.12 trên Ubuntu qua `.github/workflows/macos.yml`.

## 7. Cấu trúc thư mục

```text
INT1405-Lab12/
├── dfs_rpc.py               # TCP socket framing và ThreadingRPCServer
├── dfs_server.py            # VFS lookup, opaque handle, chunk 2x và phục hồi DataNode
├── dfs_client.py            # DFSClient với bộ nhớ đệm Close-to-Open và TTL
├── demo.py                  # Chạy 9 kịch bản NFS Close-to-Open, TTL, CRC-32 và HDFS 2x
├── test_lab12.py            # 9 kiểm thử NFS handle, TTL, Close-to-Open và HDFS 2x
├── results/
│   ├── demo_trace.txt       # Nhật ký chạy demo.py
│   └── unit_tests.txt       # Nhật ký chạy 9 kiểm thử
├── screenshots/             # 6 ảnh chụp kết quả trong terminal
├── Cau_hoi_lecture12.pdf    # Bài làm câu hỏi cuối Lecture 12
├── .github/workflows/macos.yml
└── README.md
```

## 8. Hướng dẫn cài đặt

Cài đặt [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chạy hoàn toàn bằng thư viện chuẩn, không cần cài thư viện ngoài.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab12.git
cd INT1405-Lab12
```

## 9. Hướng dẫn chạy chương trình

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

Demo khởi động một tiến trình server và ba tiến trình client bằng `spawn`. Dòng đầu nhật ký ghi PID của từng tiến trình. Mỗi client giữ cache riêng và gửi RPC qua TCP. Tiến trình chính điều phối thứ tự các thao tác để dễ theo dõi. `OPEN` sử dụng RPC `read`; `CLOSE` có bản sửa sử dụng RPC `write`.

Server tự mở cổng TCP loopback trống và tạo các thư mục `DataNode_1`, `DataNode_2`, `DataNode_3` trong `TemporaryDirectory`, sau đó tự dọn sạch khi đóng server.

## 10. Kết quả thực nghiệm

### Phần 1. NFS File Handle, Close-to-Open và kiểm tra TTL

`CLIENT_1` tra cứu `/docs/file.txt` nhận handle `0x9B4E3F`, ghi `'Initial v1'` (`mtime=17000050`), mở tệp và đọc trúng cache trong lúc TTL `0.2s` còn hạn. `CLIENT_2` sửa cục bộ thành `'Updated by CLIENT_2'` rồi gọi `CLOSE` đẩy lên server (`mtime=17000100`, `chunks=[103, 104]`). Sau khi chờ `0.25s`, `CLIENT_1` gọi `READ`, phát hiện `17000100 != 17000050`, hủy cache cũ và đọc đúng `'Updated by CLIENT_2'`.

![Trace NFS File Handle và Close-to-Open TTL](screenshots/01_nfs_close_to_open.png)

### Phần 2. HDFS cắt chunk 2x và phục hồi khi DataNode_2 gặp sự cố

`CLIENT_3` ghi `/data/report.log` dài 43 byte, được cắt thành 3 chunk (`106`, `107`, `108`) nhân bản 2x trên 3 DataNode. Khi gọi `fail_datanode('DataNode_2')`, Master phát hiện và tái nhân bản đủ 4 chunk bị thiếu (`103`, `104`, `106`, `107`) giữa `DataNode_1` và `DataNode_3`, giữ toàn bộ 5 chunk đang hoạt động ở mức 2 bản sao. Sau sự cố, `CLIENT_1` đọc lại nguyên vẹn chuỗi `'HDFS-Block-01--HDFS-Block-02--HDFS-Block-03'`.

![Trace HDFS cắt chunk và phục hồi DataNode](screenshots/02_hdfs_replication_recovery.png)

### Hai client cùng sửa một tệp

C1 và C2 mở cùng phiên bản. C1 giữ bản nháp trong cache, còn C2 đóng tệp trước. Khi C1 đóng, server kiểm tra `expected_mtime` dưới cùng khóa với thao tác ghi và báo xung đột. Sau khi hết TTL, C1 vẫn đọc được bản nháp; C3 mở tệp qua TCP và thấy dữ liệu C2 đã lưu.

Khi đọc chunk, server thử bản sao kế tiếp nếu tệp bị thiếu hoặc sai CRC-32. Khi DataNode quay lại, server rà các chunk thiếu bản sao rồi chép từ nguồn đã kiểm tra checksum. Nếu cả hai bản sao đều mất, hệ số nhân bản 2 không đủ để khôi phục dữ liệu.

![Hai client cùng sửa một tệp](screenshots/04_dirty_cache.png)

Các ảnh chụp terminal hiển thị từng đoạn của [nhật ký demo](results/demo_trace.txt) và [nhật ký kiểm thử](results/unit_tests.txt).

### Kiểm tra TTL không đổi, cô lập bản nháp và lỗi CRC-32

- **Đọc trong TTL và hết TTL khi `mtime` không đổi:** lần đọc trong hạn trúng cache; khi hết hạn, client kiểm tra lại `mtime` (`17000050 == 17000050`), làm mới TTL mà không tải lại nội dung và trúng cache ở lần kế tiếp.
- **Cô lập bản nháp trước `CLOSE`:** `C1` thấy ngay `'v2-draft'` trong bộ đệm cục bộ, còn `C2` dù hết TTL vẫn chỉ thấy `'v1-server'` cho tới khi `C1` gọi `close_file`.
- **Lỗi bit CRC-32:** làm hỏng 1 byte của `DataNode_3/chunk_107.bin`, thao tác đọc tự chuyển sang `DataNode_1` vẫn khớp dữ liệu gốc; khi cả hai bản sao đều hỏng, server báo `chunk 107 unavailable or corrupted`.

![Kiểm tra TTL, cô lập bản nháp và CRC-32](screenshots/05_ttl_and_crc.png)

### Tắt hai DataNode, ngoại lệ RPC và dọn chunk cũ khi ghi đè

- **Tắt hai DataNode và phục hồi 2x:** tắt `DataNode_2` rồi tắt thêm `DataNode_1`, đọc tệp hiện có vẫn đúng nhưng ghi mới bị từ chối do chỉ còn 1 node sống; khi bật lại `DataNode_2`, master tự chép bù `6` chunk lành về đủ 2 bản sao (`chunk 107` đã hỏng cả hai bản ở mục trước nên được bỏ qua).
- **Ngoại lệ RPC:** tra cứu đường dẫn thiếu (`/missing`), gọi `getattr` với handle giả (`0xBAD000`), hoặc truyền `mtime_step` bằng `0` / `-5` đều trả về `RPCError`.
- **Ghi đè tệp nhiều chunk:** ghi đè tệp `[114, 115, 116]` bằng chuỗi ngắn tạo chunk `[117]`, các chunk cũ bị xóa sạch cả trong metadata lẫn tệp `.bin` trên đĩa.

![Phục hồi hai DataNode, ngoại lệ RPC và dọn chunk cũ](screenshots/06_recovery_and_cleanup.png)

### Kết quả unittest

![Kết quả kiểm thử](screenshots/03_unit_tests.png)

## 11. Kiểm thử và xử lý ngoại lệ

Bộ [9 kiểm thử](test_lab12.py) sử dụng kết nối TCP socket thật và `FakeClock` để kiểm soát chính xác thời điểm hết hạn TTL ([log kiểm thử](results/unit_tests.txt) · [Workflow CI](.github/workflows/macos.yml)):

| Mã | Nội dung kiểm thử | Mong đợi | Trạng thái |
|---|---|---|---|
| TC01 | Tra cứu đường dẫn chưa có, sinh opaque handle nhất quán giữa `CLIENT_1..3` | Lỗi `RPCError` khi thiếu đường dẫn; handle `0x...` khớp nhau cùng tệp, khác nhau khác tệp | Đạt |
| TC02 | `write_local` chưa `close_file` so với sau khi `close_file` | `CLIENT_3` chỉ thấy dữ liệu mới sau khi `CLIENT_1` đóng tệp | Đạt |
| TC03 | Đọc trong TTL, hết TTL nhưng `mtime` không đổi, hết TTL khi `mtime` đổi | Hit cache -> giữ cache -> hủy cache và tải dữ liệu mới | Đạt |
| TC04 | Ghi 18 byte với `chunk_size=8` và kiểm tra file thật trên đĩa | Chia đúng 3 chunk (`8, 8, 2`), mỗi chunk tồn tại đủ 2 file `.bin` trên 2 DataNode | Đạt |
| TC05 | Đánh sập `DataNode_2` rồi sập tiếp `DataNode_1` | Sau mất 1 node phục hồi 2x và đọc nguyên vẹn + `CRC-32`; mất 2 node từ chối ghi mới | Đạt |
| TC06 | Cache còn bản sửa, hết TTL và có client khác đóng trước | Giữ bản nháp, báo xung đột, bảo toàn bản trên server | Đạt |
| TC07 | Hai DataNode lần lượt dừng, một node hoạt động trở lại | Đọc được dữ liệu còn lại và phục hồi đủ 2 bản sao | Đạt |
| TC08 | Mất tệp chunk thứ nhất, sau đó làm hỏng bản thứ hai | Đọc từ bản lành; báo lỗi khi hết bản hợp lệ | Đạt |
| TC09 | Hai đường dẫn gặp cùng mã handle ứng viên | Cấp handle khác và giữ nguyên nội dung tệp đầu | Đạt |

*Giới hạn mô phỏng:* Kích thước chunk đặt nhỏ (16 byte trong demo, 8 byte trong test) để quan sát việc chia khối dễ dàng trên văn bản ngắn; toàn bộ quá trình đọc/ghi chunk đi qua thư mục DataNode trên ổ đĩa tạm và dọn dẹp ngay khi kết thúc phiên chạy.

## 12. Kết luận

Mô phỏng cho thấy sự kết hợp giữa định danh bằng File Handle mờ, bộ đệm Close-to-Open kèm kiểm tra `mtime` TTL và lưu trữ chunk nhân bản 2x giải quyết được hai bài toán khác nhau trong hệ thống tệp phân tán: giảm lưu lượng RPC đọc lặp lại ở phía client trong khi vẫn bảo toàn tính toàn vẹn và khả năng phục hồi tự động dữ liệu khi có DataNode ngừng hoạt động.
