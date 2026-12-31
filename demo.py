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

    run_edge_checks()


class _FakeClock:
    def __init__(self, start=100.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def _flip_byte(path):
    with open(path, "r+b") as f:
        first = f.read(1)
        f.seek(0)
        f.write(bytes([first[0] ^ 0xFF]))


def run_edge_checks():
    server = DFSMetadataServer(chunk_size=16, replication_factor=2, initial_mtime=17000000)
    clock = _FakeClock(100.0)
    try:
        addr = server.address

        print("\n4. TTL Cache Hit and Unchanged mtime Re-validation")
        c1 = DFSClient("C1", addr, ttl=0.25, clock=clock)
        h1 = c1.lookup("/docs/stable.txt", create=True)
        c1.write_and_close(h1, "stable-v1")
        clock.advance(0.10)
        assert c1.read(h1) == "stable-v1"
        clock.advance(0.30)
        assert c1.read(h1) == "stable-v1"
        clock.advance(0.10)
        assert c1.read(h1) == "stable-v1"

        print("\n5. Dirty Local Buffer Isolation Before CLOSE")
        c2 = DFSClient("C2", addr, ttl=0.25, clock=clock)
        h2 = c1.lookup("/docs/draft.txt", create=True)
        c1.write_and_close(h2, "v1-server")
        c2.open_file(h2)
        c1.write_local(h2, "v2-draft")
        print(f"C1 reads local draft: {c1.read(h2)!r}")
        clock.advance(0.30)
        print(f"C2 after TTL before C1 CLOSE: {c2.read(h2)!r}")
        c1.close_file(h2)
        clock.advance(0.30)
        print(f"C2 after TTL after C1 CLOSE: {c2.read(h2)!r}")

        print("\n6. Corrupted Chunk CRC-32 Failover")
        c3 = DFSClient("C3", addr, ttl=0.25, clock=clock)
        h3 = c3.lookup("/data/crc.txt", create=True)
        payload = "CRC-Block-01--CRC-Block-02--CRC-End!"
        res3 = c3.write_and_close(h3, payload)
        cid = res3["chunk_ids"][0]
        dn_a, dn_b = res3["chunk_replicas"][str(cid)]
        path_a = os.path.join(server.datanodes[dn_a]["dir"], f"chunk_{cid}.bin")
        path_b = os.path.join(server.datanodes[dn_b]["dir"], f"chunk_{cid}.bin")
        _flip_byte(path_a)
        got = call(addr, "read", {"handle": h3})["data"]
        print(f"Corrupted {dn_a}/chunk_{cid}.bin -> fallback to {dn_b}, match={got == payload}")
        assert got == payload
        _flip_byte(path_b)
        try:
            call(addr, "read", {"handle": h3})
        except RPCError as err:
            print(f"Both {dn_a} and {dn_b} corrupted -> RPCError: {err}")

        print("\n7. Double DataNode Failure and Recovery Repair")
        h4 = c3.lookup("/data/ha.txt", create=True)
        ha_data = "HA-Block-01--HA-Block-02"
        c3.write_and_close(h4, ha_data)
        call(addr, "fail_datanode", {"datanode": "DataNode_2"})
        print(f"After DataNode_2 down, alive={call(addr, 'status')['alive_datanodes']}")
        call(addr, "fail_datanode", {"datanode": "DataNode_1"})
        ok = call(addr, "read", {"handle": h4})["data"] == ha_data
        print(f"After DataNode_1 down, existing file read OK={ok}")
        try:
            call(addr, "write", {"handle": h4, "data": "new-write"})
        except RPCError as err:
            print(f"1 alive node left, WRITE rejected: {err}")
        rec = call(addr, "recover_datanode", {"datanode": "DataNode_2"})
        print(f"Recovered DataNode_2 -> repaired={len(rec['repairs'])} healthy chunks, alive={call(addr, 'status')['alive_datanodes']}")

        print("\n8. Missing Path, Invalid Handle, and mtime_step Guards")
        bad_calls = [
            ("lookup('/missing', False)", lambda: call(addr, "lookup", {"path": "/missing", "create": False})),
            ("getattr('0xBAD000')", lambda: call(addr, "getattr", {"handle": "0xBAD000"})),
            ("write(h1, 'x', mtime_step=0)", lambda: call(addr, "write", {"handle": h1, "data": "x", "mtime_step": 0})),
            ("write(h1, 'x', mtime_step=-5)", lambda: call(addr, "write", {"handle": h1, "data": "x", "mtime_step": -5})),
        ]
        for label, fn in bad_calls:
            try:
                fn()
            except RPCError as err:
                print(f"{label} -> RPCError: {err}")

        print("\n9. Multi-Chunk Overwrite and Old Chunk Cleanup")
        h5 = c1.lookup("/data/overwrite.log", create=True)
        w1 = c1.write_and_close(h5, "First-Version-01--First-Version-02--End")
        old_ids = w1["chunk_ids"]
        w2 = c1.write_and_close(h5, "Short-v2")
        new_ids = w2["chunk_ids"]
        remaining = sorted(int(k) for k in call(addr, "status")["chunks"].keys())
        old_left = [c for c in old_ids if c in remaining]
        old_files = [
            f"{dn}/chunk_{c}.bin"
            for c in old_ids
            for dn in server.datanodes
            if os.path.exists(os.path.join(server.datanodes[dn]["dir"], f"chunk_{c}.bin"))
        ]
        print(f"Old chunks={old_ids} -> New chunks={new_ids}")
        print(f"Old chunks in metadata={old_left}, old .bin files on disk={old_files}")
        assert not old_left and not old_files
    finally:
        server.close()


if __name__ == "__main__":
    import sys
    sys.stdout.reconfigure(line_buffering=True)
    demo()
