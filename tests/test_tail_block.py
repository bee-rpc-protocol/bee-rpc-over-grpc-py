#!/usr/bin/env python3
"""A block that holds the last fields of a message can be received to a directory.

Such a block has no positions: no length in the message covers only it. nodo sends a
`PoWRequired` in this form, with its bibliography in the block.

Run:  python -m pytest tests/test_tail_block.py
"""
import json
import os
import shutil
import tempfile
import unittest

from bee_rpc import block_builder, buffer_pb2
from bee_rpc.client import parse_from_buffer, serialize_to_buffer
from bee_rpc.reader import read_multiblock_directory
from bee_rpc.utils import Dir, Enviroment, METADATA_FILE_NAME, WITHOUT_BLOCK_POINTERS_FILE_NAME, \
    modify_env

FIRST = buffer_pb2.Buffer(chunk=b'first fields')
TAIL = buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=7))


class TailBlock(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='tail-block-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        os.makedirs(Enviroment.cache_dir, exist_ok=True)
        path = os.path.join(self.root, 'tail')
        with open(path, 'wb') as f:
            f.write(TAIL.SerializeToString())
        block_hash, _ = block_builder.create_block(file_path=path, copy=True)
        self.block_id = block_hash.hex()

    def _directory(self, first: bytes) -> str:
        directory = tempfile.mkdtemp(dir=self.root) + os.sep
        with open(directory + '1', 'wb') as f:
            f.write(first)
        with open(directory + METADATA_FILE_NAME, 'w') as f:
            json.dump([1, [self.block_id, []]], f)
        return directory

    def _receive(self, first: bytes, mode: bool):
        sent = serialize_to_buffer(
            message_iterator=iter([Dir(dir=self._directory(first), _type=buffer_pb2.Buffer)]),
            indices={1: buffer_pb2.Buffer})
        result, = parse_from_buffer(sent, indices={1: buffer_pb2.Buffer},
                                    partitions_message_mode=mode)
        return result

    def test_read_in_memory(self):
        message = self._receive(FIRST.SerializeToString(), mode=True)
        self.assertEqual(message.SerializeToString(),
                         FIRST.SerializeToString() + TAIL.SerializeToString())

    def test_read_to_a_directory(self):
        for name, first in (('with fields before', FIRST.SerializeToString()),
                            ('only the block', b'')):
            with self.subTest(name):
                result = self._receive(first, mode=False)
                with open(os.path.join(result.dir, METADATA_FILE_NAME)) as f:
                    self.assertEqual(json.load(f), [1, [self.block_id, []], 2])
                with open(os.path.join(result.dir, WITHOUT_BLOCK_POINTERS_FILE_NAME), 'rb') as f:
                    self.assertEqual(f.read(), first)
                self.assertEqual(b''.join(read_multiblock_directory(result.dir)),
                                 first + TAIL.SerializeToString())


if __name__ == '__main__':
    unittest.main()
