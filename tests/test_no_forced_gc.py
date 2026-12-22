#!/usr/bin/env python3
"""The library does not force a garbage collection while it reads.

A full collection examines all the objects of the process, not only the ones of the
library. One collection for each file of a multiblock made each read slow in an
application with a large heap.

Run:  python -m pytest tests/test_no_forced_gc.py
"""
import gc
import os
import shutil
import tempfile
import unittest

from bee_rpc import block_builder, buffer_pb2
from bee_rpc.client import read_from_file, write_to_file
from bee_rpc.reader import read_multiblock_directory
from bee_rpc.utils import Dir, modify_env

LEAVES = 5


class NoForcedCollection(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='no-forced-gc-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)

        message = buffer_pb2.Buffer()
        ids = []
        self.contents = []
        for i in range(LEAVES):
            path = os.path.join(self.root, 'leaf%d' % i)
            self.contents.append(os.urandom(4096))
            with open(path, 'wb') as f:
                f.write(self.contents[-1])
            block_hash, pointer = block_builder.create_block(file_path=path, copy=True)
            message.block.hashes.add().value = pointer.SerializeToString()
            ids.append(block_hash)
        _, self.directory = block_builder.build_multiblock(message, blocks=ids)

    def _count_collections(self):
        """Give a list that gets one item for each collection.

        The automatic collector is off until the end of the test. Thus each
        collection in the list is a forced one, however the code calls it.
        """
        collections = []

        def callback(phase, info):
            if phase == 'start':
                collections.append(info['generation'])

        if gc.isenabled():
            self.addCleanup(gc.enable)
        gc.disable()
        gc.callbacks.append(callback)
        self.addCleanup(gc.callbacks.remove, callback)
        return collections

    def _assert_has_all_leaves(self, content: bytes):
        for leaf in self.contents:
            self.assertIn(leaf, content)

    def _expansion(self, directory: str) -> bytes:
        return b''.join(read_multiblock_directory(directory))

    def test_read_of_a_multiblock(self):
        collections = self._count_collections()
        content = self._expansion(self.directory)
        self.assertEqual(collections, [])
        self._assert_has_all_leaves(content)

    def test_write_and_read_of_a_bee_file(self):
        collections = self._count_collections()
        path = write_to_file(
            path=self.root, file_name='object',
            input=iter([Dir(dir=self.directory, _type=buffer_pb2.Buffer)]),
            indices={1: buffer_pb2.Buffer})
        results = list(read_from_file(path, indices={1: buffer_pb2.Buffer}))
        self.assertEqual(collections, [])
        self.assertEqual(len(results), 1)
        self._assert_has_all_leaves(self._expansion(results[0].dir))


if __name__ == '__main__':
    unittest.main()
