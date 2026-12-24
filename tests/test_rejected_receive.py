#!/usr/bin/env python3
"""A rejected receive to a directory leaves the cache and the block store as they were.

It removes its directory and the blocks that it stored. It does not remove a block that the
receiver had before, or that a different receive uses.

Run:  python -m pytest tests/test_rejected_receive.py
"""
import os
import shutil
import tempfile
import unittest
from unittest import mock

from bee_rpc import buffer_pb2, client
from bee_rpc.client import copy_to_block_dir, parse_from_buffer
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

    def _tree(self) -> list:
        return sorted(os.path.relpath(os.path.join(path, name), self.root)
                      for path, directories, files in os.walk(self.root)
                      for name in directories + files)

    def _has(self, identifier: str) -> bool:
        return os.path.exists(Enviroment.block_dir + identifier)

    @staticmethod
    def _receive(buffers, mode: bool = False):
        head = buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1), chunk=b'first')

        def stream():
            yield head
            for item in buffers:
                if callable(item):  # Something that occurs while the receive is in progress.
                    item()
                else:
                    # A copy: the receive changes the end marker that it gets.
                    yield buffer_pb2.Buffer.FromString(item.SerializeToString())

        result, = parse_from_buffer(stream(), indices={1: bytes if mode else buffer_pb2.Buffer},
                                    partitions_message_mode=mode)
        return result

    def _rejected(self, buffers, error: str = 'Invalid block'):
        with self.assertRaisesRegex(Exception, error):
            self._receive(buffers)

    def _check_nothing_left(self, buffers, error: str = 'Invalid block'):
        before = self._tree()
        self._rejected(buffers, error)
        self.assertEqual(self._tree(), before)

    def test_the_directory_is_rejected(self):
        self._check_nothing_left(LEAF_BLOCK + [AFTER, END])

    def test_a_nested_block_is_rejected_with_the_directory(self):
        self._check_nothing_left(OUTER_BLOCK + [AFTER, END])

    def test_the_block_around_a_stored_block_has_a_wrong_id(self):
        buffers = block(block_id(b'other'), chunk(b'outer:'), *LEAF_BLOCK)
        with self.assertRaises(BlockIdMismatch):
            self._receive(buffers + [END])
        self.assertEqual(os.listdir(Enviroment.block_dir), [])
        self.assertEqual(os.listdir(Enviroment.cache_dir), [])

    def test_the_stream_fails_after_a_block(self):
        def fail():
            raise RuntimeError('connection lost')

        self._check_nothing_left(LEAF_BLOCK + [fail], 'connection lost')

    def test_the_metadata_cannot_be_written(self):
        with mock.patch.object(client.json, 'dump', side_effect=OSError('disk full')):
            self._check_nothing_left(LEAF_BLOCK + [END], 'disk full')

    def test_the_single_file_cannot_be_moved(self):
        with mock.patch.object(client.shutil, 'move', side_effect=OSError('disk full')):
            self._check_nothing_left([END], 'disk full')

    def test_a_block_from_before_stays(self):
        self._receive(OUTER_BLOCK + [END])
        self._check_nothing_left(OUTER_BLOCK + [AFTER, END])
        self.assertTrue(self._has(OUTER) and self._has(LEAF))

    def test_a_block_that_a_different_receive_uses_stays(self):
        results = []
        self._rejected(OUTER_BLOCK + [
            lambda: results.append(self._receive(block(OUTER) + [END])), AFTER, END])
        self.assertTrue(self._has(OUTER) and self._has(LEAF))
        self.assertEqual(len(results), 1)

    def test_a_block_stays_until_the_last_receive_that_uses_it_fails(self):
        def second():
            self._rejected(LEAF_BLOCK + [AFTER, END])
            self.assertTrue(self._has(LEAF))  # The first receive still uses it.

        self._check_nothing_left(LEAF_BLOCK + [second, AFTER, END])

    def test_the_second_receive_removes_the_block_of_a_failed_one(self):
        def first_in_progress():
            # The second receive finds the block, and then the first one fails before it.
            self._rejected(LEAF_BLOCK + [
                lambda: self.assertTrue(self._has(LEAF)), AFTER, END])

        self._check_nothing_left(LEAF_BLOCK + [first_in_progress, AFTER, END])

    def test_a_block_that_the_application_stores_stays(self):
        path = os.path.join(self.root, 'leaf')
        with open(path, 'wb') as f:
            f.write(b'leaf')
        self._rejected(LEAF_BLOCK + [lambda: copy_to_block_dir(LEAF, path), AFTER, END])
        self.assertTrue(self._has(LEAF))

    def test_a_read_in_memory_does_not_keep_the_block(self):
        messages = []
        self._check_nothing_left(LEAF_BLOCK + [
            lambda: messages.append(self._receive(block(LEAF) + [END], mode=True)),
            AFTER, END])
        self.assertEqual(len(messages), 1)


if __name__ == '__main__':
    unittest.main()
