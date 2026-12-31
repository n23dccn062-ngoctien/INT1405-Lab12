import os
import unittest

from dfs_client import DFSClient
from dfs_rpc import RPCError, call
from dfs_server import DFSMetadataServer


class FakeClock:
    def __init__(self, start=0.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class DFSLab12Test(unittest.TestCase):
    def setUp(self):
        self.logs = []
        self.server = DFSMetadataServer(
            chunk_size=8,
            replication_factor=2,
            initial_mtime=17000000,
            log=self.logs.append,
        )
        self.addCleanup(self.server.close)
        self.clock = FakeClock()
        self.c1 = DFSClient("CLIENT_1", self.server.address, ttl=10.0, clock=self.clock, log=lambda _: None)
        self.c2 = DFSClient("CLIENT_2", self.server.address, ttl=10.0, clock=self.clock, log=lambda _: None)
        self.c3 = DFSClient("CLIENT_3", self.server.address, ttl=10.0, clock=self.clock, log=lambda _: None)

    def test_nfs_opaque_file_handle_and_vfs_lookup(self):
        with self.assertRaises(RPCError):
            self.c1.lookup("/missing.txt")

        fh1 = self.c1.lookup("/docs/a.txt", create=True)
        fh2 = self.c2.lookup("/docs/a.txt")
        fh3 = self.c3.lookup("/docs/b.txt", create=True)
        self.assertTrue(fh1.startswith("0x"))
        self.assertEqual(fh1, fh2)
        self.assertNotEqual(fh1, fh3)

    def test_close_to_open_buffering_and_flush(self):
        fh = self.c1.lookup("/docs/cto.txt", create=True)
        self.c1.write_and_close(fh, "v1")
        self.assertEqual(self.c2.open_file(fh), "v1")

        # CLIENT_1 ghi cục bộ chưa close -> CLIENT_3 mở vẫn thấy v1
        self.c1.write_local(fh, "v2-unflushed")
        self.assertEqual(self.c3.open_file(fh), "v1")

        # Sau khi CLIENT_1 close -> CLIENT_3 mở mới thấy v2-unflushed
        self.c1.close_file(fh)
        self.assertEqual(self.c3.open_file(fh), "v2-unflushed")

    def test_ttl_expiration_and_cache_invalidation(self):
        traces = []
        client = DFSClient("CLIENT_1", self.server.address, ttl=5.0, clock=self.clock, log=traces.append)
        fh = client.lookup("/docs/ttl.txt", create=True)
        self.c2.write_and_close(fh, "first")
        self.assertEqual(client.open_file(fh), "first")

        # Sửa trên server nhưng TTL của CLIENT_1 chưa hết -> đọc từ cache
        self.c2.write_and_close(fh, "second")
        self.clock.advance(2.0)
        self.assertEqual(client.read(fh), "first")

        # Hết TTL nhưng nếu mtime không đổi -> giữ nguyên cache
        self.clock.advance(6.0)
        fh_same = client.lookup("/docs/same.txt", create=True)
        client.open_file(fh_same)
        self.clock.advance(6.0)
        client.read(fh_same)
        self.assertTrue(any("Cache valid" in t for t in traces))

        # Hết TTL trên /docs/ttl.txt có mtime đổi -> hủy cache và tải bản mới
        self.assertEqual(client.read(fh), "second")
        self.assertTrue(any("Local cache invalidated!" in t for t in traces))

    def test_hdfs_chunk_slicing_and_2x_replication_on_disk(self):
        fh = self.c1.lookup("/data/chunks.bin", create=True)
        payload = "0123456789ABCDEFGH"  # 18 bytes -> 3 chunks (8, 8, 2)
        res = self.c1.write_and_close(fh, payload)
        self.assertEqual(len(res["chunk_ids"]), 3)
        for cid_str, replicas in res["chunk_replicas"].items():
            self.assertEqual(len(replicas), 2)
            for dn in replicas:
                chunk_path = os.path.join(self.server.datanodes[dn]["dir"], f"chunk_{cid_str}.bin")
                self.assertTrue(os.path.exists(chunk_path))

    def test_hdfs_datanode_failure_recovery_and_checksum(self):
        fh = self.c1.lookup("/data/recover.log", create=True)
        payload = "CHUNK-ALPHA-BETA-GAMMA-DELTA"
        self.c1.write_and_close(fh, payload)

        recovery = call(self.server.address, "fail_datanode", {"datanode": "DataNode_2"})
        self.assertGreater(len(recovery["recovered"]), 0)
        for item in recovery["recovered"]:
            self.assertEqual(len(item["replicas"]), 2)
            self.assertNotIn("DataNode_2", item["replicas"])

        # Dữ liệu đọc lại vẫn nguyên vẹn qua socket
        self.assertEqual(self.c3.open_file(fh), payload)
        self.assertTrue(any("2x restored" in l for l in self.logs))

        # Không thể ghi khi chỉ còn 1 DataNode sống (< replication_factor=2)
        call(self.server.address, "fail_datanode", {"datanode": "DataNode_1"})
        with self.assertRaises(RPCError):
            self.c1.write_and_close(fh, "fail-write")
