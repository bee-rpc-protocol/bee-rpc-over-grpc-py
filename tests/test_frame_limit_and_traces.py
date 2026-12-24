#!/usr/bin/env python3
"""A `.bee` file has a limit for one frame, and the traces have no content.

Run:  python -m pytest tests/test_frame_limit_and_traces.py
"""
import os
import shutil
import tempfile
import tracemalloc
import unittest

from bee_rpc import buffer_pb2
from bee_rpc.client import parse_from_buffer, serialize_to_buffer
from bee_rpc.reader import read_bee_file
from bee_rpc.utils import CHUNK_SIZE, Enviroment, MAX_FRAME_SIZE, modify_env

SECRET = b'secret-content'


class FrameLimit(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='frame-limit-')
        self.addCleanup(shutil.rmtree, self.root, True)
        self.path = os.path.join(self.root, 'file.bee')

    def _write(self, size: int, data: bytes = b''):
        with open(self.path, 'wb') as f:
            f.write(size.to_bytes(4, 'big') + data)

    def test_a_frame_over_the_limit_is_not_read(self):
        self._write(2 ** 32 - 1)
        tracemalloc.start()
        self.addCleanup(tracemalloc.stop)
        with self.assertRaisesRegex(ValueError, 'larger than the limit'):
            next(read_bee_file(self.path))
        self.assertLess(tracemalloc.get_traced_memory()[1], CHUNK_SIZE)

    def test_a_frame_of_the_limit_is_read(self):
        # The field 1: one byte of tag and 4 of length.
        data = buffer_pb2.Buffer(chunk=b'x' * (MAX_FRAME_SIZE - 5)).SerializeToString()
        self.assertEqual(len(data), MAX_FRAME_SIZE)
        self._write(len(data), data)
        self.assertEqual(len(next(read_bee_file(self.path)).chunk), MAX_FRAME_SIZE - 5)


class TracesHaveNoContent(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='traces-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        os.makedirs(Enviroment.cache_dir, exist_ok=True)

    def test_send_and_receive(self):
        message = buffer_pb2.Buffer(chunk=SECRET)
        for message_field, sent in ((buffer_pb2.Buffer, message), (bytes, SECRET)):
            for mode in (True, False):
                with self.subTest(message_field=message_field, mode=mode):
                    lines = []
                    stream = serialize_to_buffer(
                        message_iterator=iter([sent]), indices={1: message_field}, debug=lines.append)
                    list(parse_from_buffer(stream, indices={1: message_field},
                                           partitions_message_mode=mode, debug=lines.append))
                    self.assertTrue(lines)
                    self.assertNotIn('secret', '\\n'.join(map(str, lines)))

    def test_an_error_of_conversion(self):
        lines = []
        with self.assertRaises(Exception) as raised:
            list(parse_from_buffer(
                iter([buffer_pb2.Buffer(chunk=SECRET, separator=True)]), indices={1: int},
                partitions_message_mode=True, debug=lines.append))
        self.assertIn('ValueError', str(raised.exception))
        self.assertNotIn('secret', str(raised.exception) + ''.join(map(str, lines)))
        self.assertTrue(raised.exception.__suppress_context__)


if __name__ == '__main__':
    unittest.main()
