from contextlib import ExitStack
from concurrent.futures import ProcessPoolExecutor
import multiprocessing
import os
import time

from dfs_client import DFSClient
from dfs_rpc import RPCError, call
from dfs_server import DFSMetadataServer


def start_client(name, address):
    global client
    client = DFSClient(name, address, ttl=0.2, log=lambda line: print(line, flush=True))


def client_call(method, *args, **kwargs):
    return getattr(client, method)(*args, **kwargs)


def launch_client(stack, name, address):
    pool = stack.enter_context(ProcessPoolExecutor(
        max_workers=1, mp_context=multiprocessing.get_context("spawn"),
        initializer=start_client, initargs=(name, address),
    ))
    print(f"{name} PID={pool.submit(os.getpid).result()}", flush=True)

    def invoke(method, *args, **kwargs):
        return pool.submit(client_call, method, *args, **kwargs).result(timeout=15)
    return invoke


def demo():
    with ExitStack() as stack:
        server = DFSMetadataServer(chunk_size=16, replication_factor=2, initial_mtime=17000000)
        stack.callback(server.close)
        print(f"VFS/HDFS Metadata Server PID={os.getpid()} listening on {server.address}", flush=True)

        c1 = launch_client(stack, "CLIENT_1", server.address)
        c2 = launch_client(stack, "CLIENT_2", server.address)
        c3 = launch_client(stack, "CLIENT_3", server.address)

        print("1. NFS File Handle, Close-to-Open & TTL Cache Validation")
        fh = c1("lookup", "/docs/file.txt", create=True)
        c1("write_and_close", fh, "Initial v1")
        assert c1("open_file", fh) == "Initial v1"
        assert c1("read", fh) == "Initial v1"  # Cache hit trong TTL

        # CLIENT_2 ghi mới theo Close-to-Open (buffering rồi close flush)
        fh2 = c2("lookup", "/docs/file.txt")
        c2("open_file", fh2)
        c2("write_local", fh2, "Updated by CLIENT_2")
        c2("close_file", fh2)

        # Chờ hết TTL của CLIENT_1 để kiểm tra re-validation
        time.sleep(0.25)
        latest = c1("read", fh)
        print(f"[CLIENT_1] Observed fresh data after invalidation: {latest!r}")
        assert latest == "Updated by CLIENT_2"

        print("\n2. HDFS Chunk Slicing (2x Replication) & DataNode Failure Recovery")
        big_fh = c3("lookup", "/data/report.log", create=True)
        payload = "HDFS-Block-01--HDFS-Block-02--HDFS-Block-03"
        write_res = c3("write_and_close", big_fh, payload)
        print(f"Sliced into chunks: {write_res['chunk_replicas']}")

        # Mô phỏng sự cố DataNode_2
        recovery = call(server.address, "fail_datanode", {"datanode": "DataNode_2"})
        print(f"Recovered chunks count: {len(recovery['recovered'])}")

        # CLIENT_1 đọc lại toàn bộ file lớn sau khi mất DataNode_2
        recovered_data = c1("open_file", big_fh)
        print(f"[CLIENT_1] Read reassembled file after DataNode_2 failure: {recovered_data!r}")
        assert recovered_data == payload

        status = call(server.address, "status")
        print(f"\nAlive DataNodes: {status['alive_datanodes']}")
        for cid, info in status["chunks"].items():
            print(f"Chunk {cid} -> replicas={info['replicas']}, size={info['size']}B")

        print("\n3. Dirty cache and competing closes", flush=True)
        c1("open_file", fh)
        c2("open_file", fh)
        c1("write_local", fh, "draft C1")
        c2("write_and_close", fh, "published C2")
        time.sleep(0.25)
        try:
            c1("close_file", fh)
        except RPCError as err:
            print(f"[CLIENT_1] CLOSE rejected: {err}")
        else:
            raise AssertionError("Expected write conflict")
        draft = c1("read", fh)
        published = c3("open_file", fh)
        print(f"After TTL: C1 retains {draft!r}, new OPEN on C3 sees {published!r}")
        assert (draft, published) == ("draft C1", "published C2")


if __name__ == "__main__":
    import sys
    sys.stdout.reconfigure(line_buffering=True)
    demo()
