#!/usr/bin/env python3
"""A skip request leaves early, and the sender gives it the time to arrive.

The receiver reads ahead of its parser after a large chunk, so a start marker does not wait
behind the work on the blocks before it. The sender waits for the request before a large
body, but only if the peer sent a request in this call, and not longer than the body needs.

The tests of the sender have a clock of their own, so they do not depend on time. The others
use a time limit only to fail.

Run:  python -m pytest tests/test_early_skip.py
"""
import os
import shutil
import tempfile
import threading
import types
import unittest

from bee_rpc import buffer_pb2, control as control_module
from bee_rpc.client import skip_requested_blocks
from bee_rpc.control import BODY_BYTES_PER_SECOND, BYTES_FOR_A_SMALL_BUFFER, LARGE_CHUNK_BYTES, \
    StreamControl, skip_buffer, skipped_block_id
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
            chunk(FULL_CHUNK), marker(SMALL), chunk(b'body'), marker(SMALL), marker(BIG)]))
        # The parser took one buffer, and is busy with it.
        self.assertEqual(next(stream).chunk, FULL_CHUNK)
        request = self.control.next_outbound(timeout=LIMIT_SECONDS)
        self.assertIsNotNone(request, 'the request waits for the parser')
        self.assertEqual(skipped_block_id(request), BIG)
        # The parser still gets each buffer, in order.
        self.assertEqual([b.HasField('block') for b in stream], [True, False, True, True])

    def test_no_thread_reads_small_buffers(self):
        readers = []

        def source():
            for _ in range(50):
                readers.append(threading.current_thread())
                yield chunk(b'small')

        self.assertEqual(len(list(self.control.reader(source()))), 50)
        self.assertEqual(set(readers), {threading.current_thread()})

    def test_the_thread_stops_after_a_few_small_buffers(self):
        readers = []

        def source():
            for buffer in [chunk(b'x' * LARGE_CHUNK_BYTES)] + [chunk(b'small')] * 50:
                readers.append(threading.current_thread())
                yield buffer

        self.assertEqual(len(list(self.control.reader(source()))), 51)
        others = [t for t in readers if t is not threading.current_thread()]
        self.assertEqual(len(others), LARGE_CHUNK_BYTES // BYTES_FOR_A_SMALL_BUFFER)

    def test_the_end_marker_of_a_block_that_was_received_does_not_ask(self):
        def source():
            yield chunk(FULL_CHUNK)  # From here a thread reads.
            yield marker(SMALL)
            yield chunk(b'body')
            self.hold(SMALL)  # The parser stored it before its end marker is read.
            yield marker(SMALL)

        self.assertEqual(len(list(self.control.reader(source()))), 4)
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
        for first in (b'first', FULL_CHUNK):
            with self.subTest(size=len(first)):
                def source():
                    yield chunk(first)
                    raise ValueError('broken')

                stream = self.control.reader(source())
                self.assertEqual(next(stream).chunk, first)
                with self.assertRaisesRegex(ValueError, 'broken'):
                    next(stream)

    def test_watch_continues_after_the_parser_stops(self):
        for watch_first in (False, True):
            for request in (b'request', FULL_CHUNK):
                with self.subTest(watch_first=watch_first, size=len(request)):
                    self._watch(watch_first, request)

    def _watch(self, watch_first, request):
        control = StreamControl()
        parser_stopped, read = threading.Event(), threading.Event()

        def source():
            yield chunk(request)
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
    """The peer asks for the skip of SMALL `answer` seconds after its start marker."""

    BODY_SECONDS = 2 * CHUNK_SIZE / BODY_BYTES_PER_SECOND

    def setUp(self):
        super().setUp()
        self.now = 1000.0
        self.waited = 0.0
        self.on_wait = lambda: None
        self.addCleanup(setattr, control_module, 'time', control_module.time)
        control_module.time = types.SimpleNamespace(monotonic=lambda: self.now)

        def wait(timeout):
            self.waited += timeout
            self.now += timeout
            self.on_wait()

        self.control._skip_arrived.wait = wait

    def send(self, *buffers, answer=None):
        """The number of bytes that go out for each block."""
        sent, current = {}, None
        for buffer in skip_requested_blocks(iter(buffers), control=self.control):
            if buffer.HasField('block'):
                block_id = buffer.block.hashes[0].value.hex()
                current = None if current == block_id else block_id
                sent.setdefault(block_id, 0)
                if current == SMALL and answer is not None:
                    self.now += answer
                    self.control.observe(skip_buffer(SMALL))
            else:
                sent[current] += len(buffer.chunk)
        return sent

    def block(self, block_id):
        """A block of two chunks, which the sender holds."""
        with open(self.blocks + block_id, 'wb') as f:
            f.truncate(2 * CHUNK_SIZE)
        return [marker(block_id)] + [chunk(FULL_CHUNK)] * 2 + [marker(block_id)]

    def test_no_chunk_goes_out_before_the_request_arrives(self):
        self.on_wait = lambda: self.control._skip.add(BIG)
        sent = self.send(*self.block(SMALL), *self.block(BIG), answer=0.001)
        self.assertEqual(sent, {SMALL: 0, BIG: 0})

    def test_a_peer_that_sent_no_request_is_not_waited_for(self):
        sent = self.send(*self.block(SMALL), *self.block(BIG))
        self.assertEqual(sent, {SMALL: 2 * CHUNK_SIZE, BIG: 2 * CHUNK_SIZE})
        self.assertEqual(self.waited, 0)

    def test_the_wait_ends_after_two_times_the_answer_time(self):
        sent = self.send(*self.block(SMALL), *self.block(BIG), answer=0.001)
        self.assertEqual(sent, {SMALL: 0, BIG: 2 * CHUNK_SIZE})
        self.assertAlmostEqual(self.waited, 0.002)

    def test_no_wait_for_an_answer_that_needs_more_time_than_the_body(self):
        self.send(*self.block(SMALL), *self.block(BIG), answer=self.BODY_SECONDS * 1.1)
        self.assertEqual(self.waited, 0)

    def test_all_the_waits_of_a_call_take_at_most_the_time_of_the_largest_body(self):
        for share in (0.05, 0.3, 0.9):
            with self.subTest(share=share):
                self.waited, self.control._waited, self.control._answer_time = 0.0, 0.0, 0.0
                self.control._skip.clear()
                blocks = [b for i in range(100) for b in self.block('%064x' % i)]
                self.send(*self.block(SMALL), *blocks, answer=self.BODY_SECONDS * share)
                self.assertGreater(self.waited, 0)
                self.assertLessEqual(self.waited, self.BODY_SECONDS * 1.0001)

    def test_a_small_body_does_not_wait(self):
        self.send(*self.block(SMALL), marker(BIG), chunk(b'small'), marker(BIG), answer=0.001)
        self.assertEqual(self.waited, 0)


if __name__ == '__main__':
    unittest.main()
