#!/usr/bin/env python3
"""A receive to a directory can have a limit of the bytes that it writes.

A message that passes it leaves nothing in the cache. The blocks that were stored before stay.

Run:  python -m pytest tests/test_dir_limit.py
"""
import os
import shutil
import tempfile
import unittest

from bee_rpc import buffer_pb2
from bee_rpc.client import parse_from_buffer
from bee_rpc.utils import Enviroment, MessageTooLarge, modify_env

END = buffer_pb2.Buffer(separator=True)


def block_id(content: bytes) -> str:
    return Enviroment.hash_factory(content).hexdigest()


def block(identifier: str, *inside) -> list:
    """The buffers of a block: its two markers and what is between them."""
    marker = buffer_pb2.Buffer(block=buffer_pb2.Buffer.Block(hashes=[
        buffer_pb2.Buffer.Block.Hash(type=Enviroment.hash_type,
                                     value=bytes.fromhex(identifier))]))
    return [marker, *inside, marker]


def chunk(content: bytes) -> buffer_pb2.Buffer:
    return buffer_pb2.Buffer(chunk=content)


LEAF_CONTENT = b'l' * 1000
LEAF = block_id(LEAF_CONTENT)
LEAF_BLOCK = block(LEAF, chunk(LEAF_CONTENT))
OUTER = block_id(b'outer:' + LEAF_CONTENT)
OUTER_BLOCK = block(OUTER, chunk(b'outer:'), *LEAF_BLOCK)


class DirLimit(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='dir-limit-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        os.makedirs(Enviroment.cache_dir, exist_ok=True)
        self.addCleanup(setattr, Enviroment, 'max_dir_size', None)

    @staticmethod
    def _receive(buffers, **kwargs) -> str:
        def stream():
            yield buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1))
            for item in buffers:
                # A copy: the receive changes the end marker that it gets.
                yield buffer_pb2.Buffer.FromString(item.SerializeToString())

        result, = parse_from_buffer(stream(), indices={1: buffer_pb2.Buffer},
                                    partitions_message_mode=False, **kwargs)
        return result.dir

    @staticmethod
    def _files(top: str) -> dict:
        """Each path below `top`, with its size. The size of a directory is None."""
        return {os.path.relpath(os.path.join(path, name), top):
                None if name in directories else os.path.getsize(os.path.join(path, name))
                for path, directories, files in os.walk(top)
                for name in directories + files}

    def _written(self) -> int:
        return sum(size or 0 for top in (Enviroment.cache_dir, Enviroment.block_dir)
                   for size in self._files(top).values())

    def _check_limit(self, buffers, blocks_before: list = ()):
        """The exact number of bytes that the receive writes is accepted, one less is not."""
        before = self._written()
        self._receive(buffers)
        size = self._written() - before
        shutil.rmtree(Enviroment.cache_dir)
        os.makedirs(Enviroment.cache_dir)
        for name in os.listdir(Enviroment.block_dir):
            if name not in blocks_before:
                path = Enviroment.block_dir + name
                shutil.rmtree(path) if os.path.isdir(path) else os.remove(path)

        blocks = self._files(Enviroment.block_dir)
        with self.assertRaises(MessageTooLarge):
            self._receive(buffers, max_dir_size=size - 1)
        self.assertEqual(self._files(Enviroment.cache_dir), {})
        after = self._files(Enviroment.block_dir)
        self.assertEqual({k: after[k] for k in blocks}, blocks)  # None is removed or changed.
        self.assertFalse([name for name in after if '.tmp-' in name])

        self._receive(buffers, max_dir_size=size)
        return size

    def test_there_is_no_limit_by_default(self):
        self.assertIsNone(Enviroment.max_dir_size)
        self._receive([chunk(b'z' * 5000), END])

    def test_a_single_file(self):
        self.assertEqual(self._check_limit([chunk(b'ab' * 100), chunk(b'cd' * 100), END]), 400)

    def test_a_new_block_counts(self):
        self.assertGreater(self._check_limit(LEAF_BLOCK + [END]), len(LEAF_CONTENT))

    def test_a_nested_block(self):
        self.assertGreater(self._check_limit(OUTER_BLOCK + [END]), 2 * len(LEAF_CONTENT))

    def test_a_block_that_is_here_does_not_count_and_stays(self):
        with open(Enviroment.block_dir + LEAF, 'wb') as f:
            f.write(LEAF_CONTENT)
        # This block has no positions, so `wbp.bin` gets its content. That write counts.
        size = self._check_limit(LEAF_BLOCK + [END], [LEAF])
        self.assertGreater(size, len(LEAF_CONTENT))
        self.assertLess(size, 2 * len(LEAF_CONTENT))

    def test_markers_of_blocks_with_no_content_count(self):
        empty = block(block_id(b''))
        with self.assertRaises(MessageTooLarge):
            self._receive(empty * 100 + [END], max_dir_size=1000)
        self.assertEqual(self._files(Enviroment.cache_dir), {})

    def test_modify_env_sets_the_limit_and_the_argument_replaces_it(self):
        modify_env(max_dir_size=3)
        with self.assertRaises(MessageTooLarge):
            self._receive([chunk(b'abcd'), END])
        modify_env()  # A call without the limit keeps it.
        self.assertEqual(Enviroment.max_dir_size, 3)
        self._receive([chunk(b'abcd'), END], max_dir_size=4)


if __name__ == '__main__':
    unittest.main()
