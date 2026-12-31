"""VFS / Metadata Server (NFS File Handles + Close-to-Open mtime + HDFS 2x Chunk Storage)."""
import hashlib
import os
import shutil
import tempfile
import threading
import zlib

from dfs_rpc import RPCEndpoint


class DFSMetadataServer:
    """Quản lý bảng tra cứu VFS, File Handle mờ và lưu trữ chunk nhân bản 2x trên DataNode."""

    def __init__(
        self,
        host="127.0.0.1",
        port=0,
        chunk_size=16,
        replication_factor=2,
        initial_mtime=17000000,
        storage_root=None,
        log=print,
    ):
        self.chunk_size = chunk_size
        self.replication_factor = replication_factor
        self.mtime_clock = initial_mtime
        self.log = log
        self._lock = threading.Lock()

        self._temp_dir = None
        if storage_root is None:
            self._temp_dir = tempfile.TemporaryDirectory(prefix="dfs_datanodes_")
            self.storage_root = self._temp_dir.name
        else:
            self.storage_root = storage_root
            os.makedirs(self.storage_root, exist_ok=True)

        self.datanodes = {}
        for dn in ("DataNode_1", "DataNode_2", "DataNode_3"):
            dn_dir = os.path.join(self.storage_root, dn)
            os.makedirs(dn_dir, exist_ok=True)
            self.datanodes[dn] = {"alive": True, "dir": dn_dir}

        self.vfs_table = {}     # path -> handle
        self.inodes = {}        # handle -> metadata dict
        self.chunks = {}        # chunk_id -> {"replicas": [...], "checksum": int, "size": int}
        self._next_inode = 1
        self._next_chunk_id = 101

        methods = {
            "lookup": self.lookup,
            "getattr": self.getattr,
            "read": self.read,
            "write": self.write,
            "fail_datanode": self.fail_datanode,
            "recover_datanode": self.recover_datanode,
            "status": self.status,
        }
        self.endpoint = RPCEndpoint(methods, host=host, port=port)
        self.address = self.endpoint.address

    def close(self):
        self.endpoint.close()
        if self._temp_dir is not None:
            self._temp_dir.cleanup()
            self._temp_dir = None

    @staticmethod
    def _make_handle(volume_id, inode, generation=1):
        digest = hashlib.sha256(f"{volume_id}:{inode}:{generation}".encode()).hexdigest()[:6].upper()
        return f"0x{digest}"

    def _alive_datanodes(self):
        return [dn for dn, info in self.datanodes.items() if info["alive"]]

    def _write_chunk_to_dn(self, dn_name, chunk_id, raw_bytes):
        path = os.path.join(self.datanodes[dn_name]["dir"], f"chunk_{chunk_id}.bin")
        with open(path, "wb") as f:
            f.write(raw_bytes)

    def _read_chunk_from_dn(self, dn_name, chunk_id):
        path = os.path.join(self.datanodes[dn_name]["dir"], f"chunk_{chunk_id}.bin")
        with open(path, "rb") as f:
            return f.read()

    def _verified_chunk(self, dn, cid):
        try:
            data = self._read_chunk_from_dn(dn, cid)
        except FileNotFoundError:
            return None
        if zlib.crc32(data) == self.chunks[cid]["checksum"]:
            return data
        return None

    def _store_chunks(self, payload_bytes):
        if not payload_bytes:
            slices = [b""]
        else:
            slices = [
                payload_bytes[i : i + self.chunk_size]
                for i in range(0, len(payload_bytes), self.chunk_size)
            ]

        alive = self._alive_datanodes()
        if len(alive) < self.replication_factor:
            raise ValueError("insufficient alive DataNodes for 2x replication")

        chunk_ids = []
        for idx, part in enumerate(slices):
            cid = self._next_chunk_id
            self._next_chunk_id += 1
            # Xoay vòng danh sách DataNode để phân tán chunk đồng đều.
            start = (cid + idx) % len(alive)
            targets = [alive[(start + k) % len(alive)] for k in range(self.replication_factor)]
            for dn in targets:
                self._write_chunk_to_dn(dn, cid, part)
            self.chunks[cid] = {
                "replicas": targets,
                "checksum": zlib.crc32(part),
                "size": len(part),
            }
            chunk_ids.append(cid)
        return chunk_ids

    def lookup(self, path, create=False):
        with self._lock:
            handle = self.vfs_table.get(path)
            if handle is None:
                if not create:
                    raise FileNotFoundError(f"path not found: {path}")
                inode = self._next_inode
                self._next_inode += 1
                generation = 1
                handle = self._make_handle(1, inode, generation)
                while handle in self.inodes:
                    generation += 1
                    handle = self._make_handle(1, inode, generation)
                chunk_ids = self._store_chunks(b"")
                self.vfs_table[path] = handle
                self.inodes[handle] = {
                    "path": path,
                    "inode": inode,
                    "generation": generation,
                    "mtime": self.mtime_clock,
                    "size": 0,
                    "chunk_ids": chunk_ids,
                }
            meta = self.inodes[handle]
            return {
                "handle": handle,
                "path": meta["path"],
                "inode": meta["inode"],
                "mtime": meta["mtime"],
                "size": meta["size"],
                "chunk_ids": list(meta["chunk_ids"]),
            }

    def getattr(self, handle):
        with self._lock:
            meta = self.inodes.get(handle)
            if meta is None:
                raise FileNotFoundError(f"invalid handle: {handle}")
            return {
                "handle": handle,
                "path": meta["path"],
                "mtime": meta["mtime"],
                "size": meta["size"],
                "chunk_ids": list(meta["chunk_ids"]),
            }

    def read(self, handle):
        with self._lock:
            meta = self.inodes.get(handle)
            if meta is None:
                raise FileNotFoundError(f"invalid handle: {handle}")
            assembled = bytearray()
            for cid in meta["chunk_ids"]:
                cinfo = self.chunks[cid]
                part = None
                for dn in cinfo["replicas"]:
                    if self.datanodes[dn]["alive"]:
                        candidate = self._verified_chunk(dn, cid)
                        if candidate is not None:
                            part = candidate
                            break
                if part is None:
                    raise ValueError(f"chunk {cid} unavailable or corrupted")
                assembled.extend(part)
            return {
                "handle": handle,
                "mtime": meta["mtime"],
                "size": meta["size"],
                "data": assembled.decode("utf-8"),
                "chunk_ids": list(meta["chunk_ids"]),
            }

    def write(self, handle, data, mtime_step=50, expected_mtime=None):
        with self._lock:
            meta = self.inodes.get(handle)
            if meta is None:
                raise FileNotFoundError(f"invalid handle: {handle}")
            if expected_mtime is not None and expected_mtime != meta["mtime"]:
                raise ValueError(f"Write conflict: expected mtime {expected_mtime}, current {meta['mtime']}")
            if type(mtime_step) is not int or mtime_step < 1:
                raise ValueError("mtime_step must be a positive integer")
            old_chunks = list(meta["chunk_ids"])
            raw = data.encode("utf-8")
            chunk_ids = self._store_chunks(raw)
            self.mtime_clock += mtime_step
            meta["mtime"] = self.mtime_clock
            meta["size"] = len(raw)
            meta["chunk_ids"] = chunk_ids
            for old_cid in old_chunks:
                old_info = self.chunks.pop(old_cid, None)
                if old_info:
                    for dn in old_info["replicas"]:
                        p = os.path.join(self.datanodes[dn]["dir"], f"chunk_{old_cid}.bin")
                        if os.path.exists(p):
                            os.remove(p)
            return {
                "handle": handle,
                "mtime": meta["mtime"],
                "size": meta["size"],
                "chunk_ids": list(chunk_ids),
                "chunk_replicas": {str(cid): list(self.chunks[cid]["replicas"]) for cid in chunk_ids},
            }

    def fail_datanode(self, datanode):
        with self._lock:
            if datanode not in self.datanodes:
                raise ValueError(f"unknown DataNode: {datanode}")
            self.datanodes[datanode]["alive"] = False
            # Xóa dữ liệu cục bộ để mô phỏng mất ổ đĩa / node hỏng hoàn toàn.
            shutil.rmtree(self.datanodes[datanode]["dir"], ignore_errors=True)

            for info in self.chunks.values():
                if datanode in info["replicas"]:
                    info["replicas"].remove(datanode)
            return {"failed": datanode, "recovered": self._repair_chunks()}

    def _repair_chunks(self):
        repairs = []
        alive = self._alive_datanodes()
        for cid, info in self.chunks.items():
            replicas = info["replicas"]
            if len(replicas) >= self.replication_factor:
                continue
            for src in replicas:
                raw = self._verified_chunk(src, cid)
                if raw is not None:
                    break
            else:
                continue
            for dst in alive:
                if dst in replicas:
                    continue
                self._write_chunk_to_dn(dst, cid, raw)
                replicas.append(dst)
                self.log(f"[HDFS_MASTER] Chunk {cid}: {src} -> {dst} ({len(replicas)}x restored).")
                repairs.append({"chunk_id": cid, "from": src, "to": dst, "replicas": list(replicas)})
                if len(replicas) == self.replication_factor:
                    break
        return repairs

    def recover_datanode(self, datanode):
        with self._lock:
            if datanode not in self.datanodes:
                raise ValueError(f"unknown DataNode: {datanode}")
            os.makedirs(self.datanodes[datanode]["dir"], exist_ok=True)
            self.datanodes[datanode]["alive"] = True
            return {"recovered": datanode, "repairs": self._repair_chunks()}

    def status(self):
        with self._lock:
            return {
                "alive_datanodes": self._alive_datanodes(),
                "files": {path: dict(self.inodes[h]) for path, h in self.vfs_table.items()},
                "chunks": {str(cid): dict(info) for cid, info in self.chunks.items()},
            }
