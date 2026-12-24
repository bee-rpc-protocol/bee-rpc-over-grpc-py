"""Which receives use the blocks that a receive in progress stored.

A receive stores a block as soon as its content is complete, so a receive that is rejected
later must remove it. But the block store is shared: in the meantime, another call can find
that block and ask its peer to skip it. Thus a block that a receive stored stays "pending"
until a receive that uses it succeeds. The last receive that uses a pending block and fails
removes it. A block that was in the store before is never pending.

This is for one process. It does not see the calls of another process that uses the same
block directory.
"""
import json
import os
import shutil
import threading
from typing import Dict, List, Set

from bee_rpc.reader import block_exists
from bee_rpc.utils import Enviroment, METADATA_FILE_NAME

_lock = threading.Lock()
_pending: Dict[str, int] = {}  # Path of a pending block -> the number of receives that use it.


def remove_path(path: str):
    if os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)
    elif os.path.exists(path):
        os.remove(path)


def _referenced(path: str) -> List[str]:
    """The paths of the blocks that the block at `path` points to."""
    if not os.path.isdir(path):
        return []
    try:
        with open(os.path.join(path, METADATA_FILE_NAME)) as f:
            return [Enviroment.block_dir + e[0] for e in json.load(f) if isinstance(e, list)]
    except (OSError, ValueError):
        return []


def _keep(path: str):
    if _pending.pop(path, None) is not None:
        for inner in _referenced(path):
            _keep(inner)


def keep_block(block_id: str):
    """The block, and the blocks that it points to, stay in the store: it has a user that
    is not a receive."""
    with _lock:
        _keep(Enviroment.block_dir + block_id)


class BlockUses:
    """The pending blocks that one receive uses. It must end with `keep` or `drop`."""

    def __init__(self):
        self._paths: Set[str] = set()

    def _add(self, path: str):
        if path not in _pending or path in self._paths:
            return
        self._paths.add(path)
        _pending[path] += 1
        for inner in _referenced(path):
            self._add(inner)

    def use(self, block_id: str) -> bool:
        """`block_exists`, and if it does, this receive uses the block."""
        path = Enviroment.block_dir + block_id
        with _lock:
            if os.path.exists(path):
                self._add(path)
                return True
        # A block that `resolve_block` gives is never pending. It is not called with the lock.
        return block_exists(block_id)

    def store(self, ready: str, block_id: str):
        """Move the complete block at `ready` into the store, if it is not there."""
        path = Enviroment.block_dir + block_id
        if self.use(block_id):  # Written meanwhile by another stream.
            remove_path(ready)
            return
        with _lock:
            if os.path.exists(path):
                remove_path(ready)
            else:
                os.replace(ready, path)
                _pending[path] = 0
            self._add(path)

    def keep(self):
        """The receive succeeded: the blocks that it uses stay."""
        with _lock:
            for path in self._paths:
                _pending.pop(path, None)
            self._paths.clear()

    def drop(self):
        """Remove the pending blocks that no other receive uses."""
        with _lock:
            for path in self._paths:
                if path not in _pending:  # Another receive kept it.
                    continue
                _pending[path] -= 1
                if not _pending[path]:
                    del _pending[path]
                    remove_path(path)
            self._paths.clear()
