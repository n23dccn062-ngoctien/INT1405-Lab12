from contextlib import ExitStack
import time

from dfs_client import DFSClient
from dfs_rpc import call
from dfs_server import DFSMetadataServer


def demo():
    with ExitStack() as stack:
        server = DFSMetadataServer(chunk_size=16, replication_factor=2, initial_mtime=17000000)
        stack.callback(server.close)
        print(f"VFS/HDFS Metadata Server listening on {server.address}\n")

        c1 = DFSClient("CLIENT_1", server.address, ttl=0.2)
        c2 = DFSClient("CLIENT_2", server.address, ttl=0.2)
        c3 = DFSClient("CLIENT_3", server.address, ttl=0.2)

        print("1. NFS File Handle, Close-to-Open & TTL Cache Validation")
        fh = c1.lookup("/docs/file.txt", create=True)
        c1.write_and_close(fh, "Initial v1")
        assert c1.open_file(fh) == "Initial v1"
        assert c1.read(fh) == "Initial v1"  # Cache hit trong TTL

        # CLIENT_2 ghi mới theo Close-to-Open (buffering rồi close flush)
        fh2 = c2.lookup("/docs/file.txt")
        c2.open_file(fh2)
        c2.write_local(fh2, "Updated by CLIENT_2")
        c2.close_file(fh2)

        # Chờ hết TTL của CLIENT_1 để kiểm tra re-validation
        time.sleep(0.25)
        latest = c1.read(fh)
        print(f"[CLIENT_1] Observed fresh data after invalidation: {latest!r}")
        assert latest == "Updated by CLIENT_2"

        print("\n2. HDFS Chunk Slicing (2x Replication) & DataNode Failure Recovery")
        big_fh = c3.lookup("/data/report.log", create=True)
        payload = "HDFS-Block-01--HDFS-Block-02--HDFS-Block-03"
        write_res = c3.write_and_close(big_fh, payload)
        print(f"Sliced into chunks: {write_res['chunk_replicas']}")

        # Mô phỏng sự cố DataNode_2
        recovery = call(server.address, "fail_datanode", {"datanode": "DataNode_2"})
        print(f"Recovered chunks count: {len(recovery['recovered'])}")

        # CLIENT_1 đọc lại toàn bộ file lớn sau khi mất DataNode_2
        c1.cache.pop(big_fh, None)
        recovered_data = c1.open_file(big_fh)
        print(f"[CLIENT_1] Read reassembled file after DataNode_2 failure: {recovered_data!r}")
        assert recovered_data == payload

        status = call(server.address, "status")
        print(f"\nAlive DataNodes: {status['alive_datanodes']}")
        for cid, info in status["chunks"].items():
            print(f"Chunk {cid} -> replicas={info['replicas']}, size={info['size']}B")


if __name__ == "__main__":
    demo()
