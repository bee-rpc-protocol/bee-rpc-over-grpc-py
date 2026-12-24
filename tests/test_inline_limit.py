#!/usr/bin/env python3
"""A message in memory has a limit, the content of the held blocks included.

Run:  python -m pytest tests/test_inline_limit.py
"""
import os
import shutil
import tempfile
import unittest

from bee_rpc import block_builder, buffer_pb2
from bee_rpc.client import parse_from_buffer
from bee_rpc.utils import Enviroment, MessageTooLarge, MAX_INLINE_SIZE, block_pointer, modify_env


class InlineLimit(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='inline-limit-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        os.makedirs(Enviroment.cache_dir, exist_ok=True)
        self.addCleanup(modify_env, max_inline_size=MAX_INLINE_SIZE)

    def _parse(self, buffers, **kwargs):
        return next(parse_from_buffer(iter(buffers), indices={1: bytes},
                                      partitions_message_mode=True, **kwargs))

    def _chunks(self, *chunks):
        return [buffer_pb2.Buffer(chunk=c) for c in chunks] + [buffer_pb2.Buffer(separator=True)]

    def test_a_message_of_exactly_the_limit_is_read(self):
        self.assertEqual(self._parse(self._chunks(b'ab', b'cd'), max_inline_size=4), b'abcd')

    def test_one_byte_more_is_rejected(self):
        with self.assertRaises(MessageTooLarge):
            self._parse(self._chunks(b'ab', b'cde'), max_inline_size=4)

    def test_modify_env_sets_the_limit_and_the_argument_replaces_it(self):
        modify_env(max_inline_size=3)
        with self.assertRaises(MessageTooLarge):
            self._parse(self._chunks(b'abcd'))
        self.assertEqual(self._parse(self._chunks(b'abcd'), max_inline_size=4), b'abcd')

    def test_the_content_of_a_held_block_counts(self):
        path = os.path.join(self.root, 'content')
        with open(path, 'wb') as f:
            f.write(b'z' * 1000)
        block_hash, _ = block_builder.create_block(file_path=path, copy=True)
        marker = buffer_pb2.Buffer(block=block_pointer(block_id=block_hash))
        buffers = [marker, marker, buffer_pb2.Buffer(separator=True)]
        self.assertEqual(self._parse(buffers, max_inline_size=1000), b'z' * 1000)
        with self.assertRaises(MessageTooLarge):
            self._parse(buffers, max_inline_size=999)


if __name__ == '__main__':
    unittest.main()
