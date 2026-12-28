#!/usr/bin/env python3
"""A receive to a directory leaves in the cache only what it gives.

A receive that fails removes its directory. The blocks that it stored stay in the block folder.
A receive of a single file removes the directory too.

Run:  python -m pytest tests/test_rejected_receive.py
"""
import os
import shutil
import tempfile
import unittest
from unittest import mock

from bee_rpc import buffer_pb2, client
from bee_rpc.client import parse_from_buffer
from bee_rpc.utils import BlockIdMismatch, Enviroment, modify_env

# Content after a block with no positions: `generate_wbp_file` rejects the directory.
AFTER = buffer_pb2.Buffer(chunk=b'content after the last block')
END = buffer_pb2.Buffer(separator=True)


def block_id(content: bytes) -> str:
    return Enviroment.hash_factory(content).hexdigest()


def block(identifier: str, *inside) -> list:
    """The buffers of a block with no positions: its two markers and what is between them."""
    marker = buffer_pb2.Buffer(block=buffer_pb2.Buffer.Block(hashes=[
        buffer_pb2.Buffer.Block.Hash(type=Enviroment.hash_type,
                                     value=bytes.fromhex(identifier))]))
    return [marker, *inside, marker]


def chunk(content: bytes) -> buffer_pb2.Buffer:
    return buffer_pb2.Buffer(chunk=content)


LEAF = block_id(b'leaf')
LEAF_BLOCK = block(LEAF, chunk(b'leaf'))
OUTER = block_id(b'outer:leaf')
OUTER_BLOCK = block(OUTER, chunk(b'outer:'), *LEAF_BLOCK)


class RejectedReceive(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='rejected-receive-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        os.makedirs(Enviroment.cache_dir, exist_ok=True)

    def _cache(self) -> list:
        return sorted(os.path.relpath(os.path.join(path, name), Enviroment.cache_dir)
                      for path, directories, files in os.walk(Enviroment.cache_dir)
                      for name in directories + files)

    @staticmethod
    def _receive(buffers):
        head = buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1), chunk=b'first')

        def stream():
            yield head
            for item in buffers:
                if callable(item):  # Something that occurs while the receive is in progress.
                    item()
                else:
                    # A copy: the receive changes the end marker that it gets.
                    yield buffer_pb2.Buffer.FromString(item.SerializeToString())

        result, = parse_from_buffer(stream(), indices={1: buffer_pb2.Buffer},
                                    partitions_message_mode=False)
        return result

    def _check_nothing_left(self, buffers, blocks: list, error: str = 'Invalid block'):
        """The receive fails, the cache is as before and `blocks` are in the block folder."""
        before = self._cache()
        with self.assertRaisesRegex(Exception, error):
            self._receive(buffers)
        self.assertEqual(self._cache(), before)
        self.assertEqual(sorted(os.listdir(Enviroment.block_dir)), sorted(blocks))

    def test_the_directory_is_rejected(self):
        self._check_nothing_left(LEAF_BLOCK + [AFTER, END], [LEAF])

    def test_a_nested_block_is_rejected_with_the_directory(self):
        self._check_nothing_left(OUTER_BLOCK + [AFTER, END], [OUTER, LEAF])

    def test_the_block_around_a_stored_block_has_a_wrong_id(self):
        buffers = block(block_id(b'other'), chunk(b'outer:'), *LEAF_BLOCK)
        with self.assertRaises(BlockIdMismatch):
            self._receive(buffers + [END])
        self.assertEqual(self._cache(), [])
        self.assertEqual(os.listdir(Enviroment.block_dir), [LEAF])

    def test_the_stream_fails_after_a_block(self):
        def fail():
            raise RuntimeError('connection lost')

        self._check_nothing_left(LEAF_BLOCK + [fail], [LEAF], 'connection lost')

    def test_the_metadata_cannot_be_written(self):
        with mock.patch.object(client.json, 'dump', side_effect=OSError('disk full')):
            self._check_nothing_left(LEAF_BLOCK + [END], [LEAF], 'disk full')

    def test_the_single_file_cannot_be_moved(self):
        with mock.patch.object(client.shutil, 'move', side_effect=OSError('disk full')):
            self._check_nothing_left([END], [], 'disk full')

    def test_a_single_file_leaves_only_the_file(self):
        result = self._receive([END])
        self.assertEqual(self._cache(), [os.path.relpath(result.dir, Enviroment.cache_dir)])
        with open(result.dir, 'rb') as f:
            self.assertEqual(f.read(), b'first')

    def test_an_earlier_directory_stays(self):
        self._receive(OUTER_BLOCK + [END])
        self._check_nothing_left(OUTER_BLOCK + [AFTER, END], [OUTER, LEAF])
        self.assertNotEqual(self._cache(), [])


if __name__ == '__main__':
    unittest.main()
