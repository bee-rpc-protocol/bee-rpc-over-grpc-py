#!/usr/bin/env python3
"""A skip request leaves early, and the sender gives it the time to arrive.

The receiver reads ahead of its parser, so a start marker does not wait behind the work on
the blocks before it. The sender waits for the request before a large body, but only if the
peer sent a request in this call.

The tests replace the wait of the sender, so they do not depend on time. They use a time
limit only to fail.

Run:  python -m pytest tests/test_early_skip.py
"""
import os
import shutil
import tempfile
import threading
import unittest

from bee_rpc import buffer_pb2, control as control_module
from bee_rpc.client import skip_requested_blocks
from bee_rpc.control import StreamControl, skip_buffer, skipped_block_id
from bee_rpc.utils import CHUNK_SIZE, block_pointer, modify_env

LIMIT_SECONDS = 20
SMALL, BIG, OTHER = ('aa' * 32, 'bb' * 32, 'cc' * 32)
FULL_CHUNK = b'x' * CHUNK_SIZE


def marker(block_id):
    return buffer_pb2.Buffer(block=block_pointer(block_id=block_id))


def chunk(data):
    return buffer_pb2.Buffer(chunk=data)


class Base(unittest.TestCase):

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='early-skip-')
        self.addCleanup(shutil.rmtree, self.root, True)
        self.blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(self.blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=self.blocks)
        self.control = StreamControl()

    def hold(self, block_id):
        with open(self.blocks + block_id, 'wb') as f:
            f.write(b'held')


class ReadAhead(Base):

    def test_the_request_does_not_wait_for_the_parser(self):
        self.hold(BIG)
        stream = self.control.reader(iter([
            chunk(b'first'), marker(SMALL), chunk(b'body'), marker(SMALL), marker(BIG)]))
        # The parser took one buffer, and is busy with it.
        self.assertEqual(next(stream).chunk, b'first')
        request = self.control.next_outbound(timeout=LIMIT_SECONDS)
        self.assertIsNotNone(request, 'the request waits for the parser')
        self.assertEqual(skipped_block_id(request), BIG)
        # The parser still gets each buffer, in order.
        self.assertEqual([b.HasField('block') for b in stream], [True, False, True, True])

    def test_the_end_marker_of_a_block_that_was_received_does_not_ask(self):
        def source():
            yield marker(SMALL)
            yield chunk(b'body')
            self.hold(SMALL)  # The parser stored it before its end marker is read.
            yield marker(SMALL)

        self.assertEqual(len(list(self.control.reader(source()))), 3)
        self.assertEqual(self.control.pending_outbound(), [])

    def test_the_read_ahead_has_a_limit(self):
        taken = []

        def source():
            for i in range(100):
                taken.append(i)
                yield chunk(FULL_CHUNK)

        limit = control_module.READ_AHEAD_BYTES // CHUNK_SIZE
        for read, _ in enumerate(self.control.reader(source()), start=1):
            self.assertLessEqual(len(taken), read + 2 * limit + 1)
        self.assertEqual(read, 100)

    def test_an_error_of_the_stream_comes_after_the_buffers_before_it(self):
        def source():
            yield chunk(b'first')
            raise ValueError('broken')

        stream = self.control.reader(source())
        self.assertEqual(next(stream).chunk, b'first')
        with self.assertRaisesRegex(ValueError, 'broken'):
            next(stream)

    def test_watch_continues_after_the_parser_stops(self):
        for watch_first in (False, True):
            with self.subTest(watch_first=watch_first):
                control = StreamControl()
                parser_stopped, read = threading.Event(), threading.Event()

                def source():
                    yield chunk(b'request')
                    parser_stopped.wait(LIMIT_SECONDS)
                    yield chunk(b'not read')
                    yield skip_buffer(BIG)
                    read.set()

                stream = control.reader(source())
                next(stream)
                if watch_first:
                    control.watch()
                    stream.close()
                else:
                    stream.close()
                    control.watch()
                parser_stopped.set()
                self.assertTrue(read.wait(LIMIT_SECONDS), 'nobody reads the stream')
                self.assertTrue(control.should_skip(BIG))


class WaitForTheRequest(Base):

    def setUp(self):
        super().setUp()
        self.waits = []
        self.on_wait = lambda: None

        def wait(timeout):
            self.waits.append(timeout)
            self.on_wait()

        self.control._skip_arrived.wait = wait

    def send(self, *buffers, request_after=None):
        """The chunks that go out for each block. The peer asks for the skip of SMALL when
        it gets its start marker, if `request_after` says so."""
        sent, current = {}, None
        for buffer in skip_requested_blocks(iter(buffers), control=self.control):
            if buffer.HasField('block'):
                block_id = buffer.block.hashes[0].value.hex()
                current = None if current == block_id else block_id
                sent.setdefault(block_id, 0)
                if request_after == block_id:
                    self.control.observe(skip_buffer(block_id))
                    self.control._answer_time = LIMIT_SECONDS
            else:
                sent[current] += len(buffer.chunk)
        return sent

    def block(self, block_id, chunks=2):
        return [marker(block_id)] + [chunk(FULL_CHUNK)] * chunks + [marker(block_id)]

    def test_no_chunk_goes_out_before_the_request_arrives(self):
        self.on_wait = lambda: self.control._skip.add(BIG)
        sent = self.send(*self.block(SMALL), *self.block(BIG), request_after=SMALL)
        self.assertEqual(sent, {SMALL: 0, BIG: 0})
        self.assertEqual(len(self.waits), 1)

    def test_a_peer_that_sent_no_request_is_not_waited_for(self):
        sent = self.send(*self.block(SMALL), *self.block(BIG))
        self.assertEqual(sent, {SMALL: 2 * CHUNK_SIZE, BIG: 2 * CHUNK_SIZE})
        self.assertEqual(self.waits, [])

    def test_one_wait_in_vain_for_each_request(self):
        def nothing_arrives():
            # The time is over.
            self.control._marker_sent[BIG] = float('-inf')

        self.on_wait = nothing_arrives
        sent = self.send(*self.block(SMALL), *self.block(BIG), *self.block(OTHER),
                         request_after=SMALL)
        self.assertEqual(sent, {SMALL: 0, BIG: 2 * CHUNK_SIZE, OTHER: 2 * CHUNK_SIZE})
        self.assertEqual(len(self.waits), 1)

    def test_a_small_body_does_not_wait(self):
        self.send(*self.block(SMALL), marker(BIG), chunk(b'small'), marker(BIG),
                  request_after=SMALL)
        self.assertEqual(self.waits, [])


if __name__ == '__main__':
    unittest.main()
