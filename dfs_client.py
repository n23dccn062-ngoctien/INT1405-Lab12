"""NFS/HDFS Client qua TCP socket với bộ nhớ đệm Close-to-Open và kiểm tra TTL."""
import time

from dfs_rpc import call


class CachedEntry:
    def __init__(self, data, mtime, cached_at):
        self.data = data
        self.mtime = mtime
        self.cached_at = cached_at
        self.dirty = False


class DFSClient:
    """Client thực hiện LOOKUP, OPEN, READ (kiểm tra TTL mtime), WRITE và CLOSE."""

    def __init__(self, client_id, server_address, ttl=0.25, clock=time.monotonic, log=print):
        self.client_id = client_id
        self.server_address = server_address
        self.ttl = ttl
        self.clock = clock
        self.log = log
        self.cache = {}  # handle -> CachedEntry

    def lookup(self, path, create=False):
        res = call(self.server_address, "lookup", {"path": path, "create": create})
        handle = res["handle"]
        self.log(f"[{self.client_id}] LOOKUP path='{path}' -> Obtained FileHandle {handle}.")
        return handle

    def open_file(self, handle):
        entry = self.cache.get(handle)
        if entry is not None and entry.dirty:
            return entry.data
        res = call(self.server_address, "read", {"handle": handle})
        self.cache[handle] = CachedEntry(res["data"], res["mtime"], self.clock())
        self.log(
            f"[{self.client_id}] OPEN -> Fetched Attributes (mtime={res['mtime']}). Cached locally."
        )
        return res["data"]

    def read(self, handle):
        entry = self.cache.get(handle)
        if entry is None:
            return self.open_file(handle)

        if entry.dirty:
            return entry.data
        age = self.clock() - entry.cached_at
        if age < self.ttl:
            self.log(
                f"[{self.client_id}] READ -> Cache HIT (TTL valid, mtime={entry.mtime}) -> {entry.data!r}"
            )
            return entry.data

        attrs = call(self.server_address, "getattr", {"handle": handle})
        if attrs["mtime"] == entry.mtime:
            entry.cached_at = self.clock()
            self.log(
                f"[{self.client_id}] READ -> TTL expired. Re-validated mtime ({attrs['mtime']} == {entry.mtime}). Cache valid."
            )
            return entry.data

        self.log(
            f"[{self.client_id}] READ -> TTL expired. Re-validated mtime "
            f"({attrs['mtime']} != {entry.mtime}). Local cache invalidated!"
        )
        fresh = call(self.server_address, "read", {"handle": handle})
        self.cache[handle] = CachedEntry(fresh["data"], fresh["mtime"], self.clock())
        return fresh["data"]

    def write_local(self, handle, data):
        entry = self.cache.get(handle)
        if entry is None:
            attrs = call(self.server_address, "getattr", {"handle": handle})
            entry = CachedEntry(data, attrs["mtime"], self.clock())
            self.cache[handle] = entry
        else:
            entry.data = data
        entry.dirty = True
        self.log(f"[{self.client_id}] WRITE (buffered locally) FileHandle {handle} -> {data!r}")

    def close_file(self, handle):
        entry = self.cache.get(handle)
        if entry is None or not entry.dirty:
            self.log(f"[{self.client_id}] CLOSE FileHandle {handle} (no dirty buffers).")
            return None
        res = call(self.server_address, "write", {
            "handle": handle, "data": entry.data, "expected_mtime": entry.mtime,
        })
        entry.mtime = res["mtime"]
        entry.cached_at = self.clock()
        entry.dirty = False
        self.log(
            f"[{self.client_id}] CLOSE -> Flushed dirty buffer to server "
            f"(FileHandle {handle}, mtime={res['mtime']}, chunks={res['chunk_ids']})."
        )
        return res

    def write_and_close(self, handle, data):
        """Ghi và đóng ngay theo mô hình Close-to-Open."""
        self.write_local(handle, data)
        return self.close_file(handle)
