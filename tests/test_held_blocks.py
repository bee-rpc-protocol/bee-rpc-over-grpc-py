#!/usr/bin/env python3
"""The blocks that the receiver holds do not delay the skip request for the next block.

The parser reads and checks each block that it holds. That takes a long time for a large
block. A thread reads the stream in the meantime and asks for the next skips, and the parser
does not copy the content that it has at each new piece.

The tests do not measure time. They use a time limit only to fail.

Run:  python -m pytest tests/test_held_blocks.py
"""
import hashlib
import json
import os
import shutil
import tempfile
import threading
import tracemalloc
import unittest
from unittest import mock

from bee_rpc import buffer_pb2, client as client_module, control as control_module, \
    reader as reader_module
from bee_rpc.client import parse_from_buffer
from bee_rpc.control import BYTES_FOR_A_SMALL_BUFFER, LARGE_CHUNK_BYTES, StreamControl, \
    skipped_block_id
from bee_rpc.reader import read_block
from bee_rpc.utils import BlockIdMismatch, BlockLocation, CHUNK_SIZE, Enviroment, block_pointer, modify_env

LIMIT_SECONDS = 20
LARGE = 4 * CHUNK_SIZE


def marker(block_id):
    return buffer_pb2.Buffer(block=block_pointer(block_id=block_id))


def chunk(data):
    return buffer_pb2.Buffer(chunk=data)


class Base(unittest.TestCase):

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='held-blocks-')
        self.addCleanup(shutil.rmtree, self.root, True)
        self.blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(self.blocks)
        self.addCleanup(setattr, Enviroment, 'resolve_block', None)
        modify_env(cache_dir=self.root + os.sep, block_dir=self.blocks, skip_wbp_generation=True)
        self.addCleanup(modify_env)
        self.control = StreamControl()

    def hold(self, content):
        block_id = hashlib.sha3_256(content).hexdigest()
        with open(self.blocks + block_id, 'wb') as f:
            f.write(content)
        return block_id

    def resolve(self, content):
        """A block that only `resolve_block` finds."""
        block_id = hashlib.sha3_256(content).hexdigest()
        path = os.path.join(self.root, 'document')
        with open(path, 'wb') as f:
            f.write(b'header' + content)
        modify_env(resolve_block={block_id: BlockLocation(path, 6, len(content))}.get,
                   skip_wbp_generation=True)
        return block_id

    def parse(self, source, memory):
        return list(parse_from_buffer(source, indices={1: bytes}, control=self.control,
                                      partitions_message_mode=memory))

    def assert_no_thread(self):
        for thread in threading.enumerate():
            if thread.name == 'bee-rpc-stream-control':
                thread.join(LIMIT_SECONDS)
                self.assertFalse(thread.is_alive(), 'a thread of the read-ahead stays')


class TheRequestLeavesInTime(Base):

    def test_while_the_parser_reads_a_held_block(self):
        """The sender waits for the request for the last block, and the parser cannot
        complete the read of the first block before that request leaves."""
        contents = [b'\1' * LARGE] + [b'small %d' % i for i in range(100)] + [b'\2' * LARGE]
        for first_is_resolved in (False, True):
            ids = [self.hold(c) for c in contents]
            if first_is_resolved:
                os.remove(self.blocks + ids[0])
                self.assertEqual(self.resolve(contents[0]), ids[0])
            outer = hashlib.sha3_256(b''.join(contents)).hexdigest()
            for memory in (True, False):
                with self.subTest(memory=memory, resolved=first_is_resolved):
                    self.control = StreamControl()
                    self._exchange(contents, ids, outer, memory)

    def _exchange(self, contents, ids, outer, memory):
        requested = threading.Event()
        in_time = []
        read_block = client_module.read_block

        def slow_read(block_id, **options):
            if block_id == ids[0]:
                in_time.append(requested.wait(LIMIT_SECONDS))
            yield from read_block(block_id=block_id, **options)

        def source():
            # The parser reads a held block in Dir mode only if it is in another block, and a
            # message in memory ends after the first block that is not in another.
            yield marker(outer)
            for block_id in ids:
                yield marker(block_id)
                if block_id == ids[-1]:
                    asked = []
                    while ids[-1] not in asked:
                        request = self.control.next_outbound(timeout=LIMIT_SECONDS)
                        if request is None:
                            break
                        asked.append(skipped_block_id(request))
                    self.assertEqual(asked, ids)
                    requested.set()
                yield marker(block_id)
            yield marker(outer)
            yield buffer_pb2.Buffer(separator=True)

        with mock.patch.object(client_module, 'read_block', slow_read):
            results = self.parse(source(), memory)
        self.assertEqual(in_time, [True], 'the request waits for the parser')
        if memory:
            self.assertEqual(results, [b''.join(contents)])
        else:
            self.assertTrue(os.path.isdir(self.blocks + outer))
            shutil.rmtree(self.blocks + outer)
        self.assert_no_thread()

    def test_a_dropped_generator_leaves_no_thread(self):
        held = self.hold(b'\1' * LARGE)

        def source():
            yield marker(held)
            while True:
                yield chunk(b'not read')

        stream = self.control.reader(source())
        next(stream)
        stream.close()
        self.assert_no_thread()

    def test_an_error_of_the_stream_after_a_held_block(self):
        held = self.hold(b'\1' * LARGE)

        def source():
            yield marker(held)
            raise ValueError('broken')

        for memory in (True, False):
            with self.subTest(memory=memory):
                with self.assertRaisesRegex(ValueError, 'broken'):
                    self.parse(source(), memory)
                self.assert_no_thread()

    def test_an_error_of_the_resolver_comes_from_the_parser(self):
        def broken(block_id):
            raise ValueError('no index')

        modify_env(resolve_block=broken)
        with self.assertRaisesRegex(Exception, 'no index'):
            self.parse(iter([chunk(b'x'), marker('aa' * 32)]), True)


class TheThread(Base):

    def readers(self, *buffers, control=None):
        """How many of the buffers another thread read."""
        readers = []

        def source():
            for buffer in buffers:
                readers.append(threading.current_thread())
                yield buffer

        self.assertEqual(len(list((control or self.control).reader(source()))), len(buffers))
        self.assert_no_thread()
        return sum(t is not threading.current_thread() for t in readers)

    def test_it_reads_as_many_buffers_as_after_a_chunk_of_that_size(self):
        small = [chunk(b'small')] * 50
        content = b'\1' * LARGE_CHUNK_BYTES
        expected = LARGE_CHUNK_BYTES // BYTES_FOR_A_SMALL_BUFFER
        for block_id in (self.hold(content), self.resolve(b'\2' * LARGE_CHUNK_BYTES)):
            self.assertEqual(self.readers(marker(block_id), *small, control=StreamControl()),
                             expected)

    def test_it_does_not_start_for_other_markers(self):
        small = [chunk(b'small')] * 50
        directory = 'dd' * 32
        os.makedirs(self.blocks + directory)
        for block_id in (self.hold(b'small'), 'aa' * 32, directory):
            self.assertEqual(
                self.readers(marker(block_id), *small, marker(block_id), control=StreamControl()), 0)

    def test_a_disabled_control_reads_no_block(self):
        held = self.hold(b'\1' * LARGE)
        with mock.patch.object(control_module, 'locate_block', side_effect=AssertionError):
            self.assertEqual(self.readers(marker(held), chunk(b'x'), control=StreamControl(False)), 0)

    def test_the_limit_counts_only_the_bytes_in_memory(self):
        """A held block is larger than the limit. The thread reads the markers after it, and
        stops at the limit of the bytes that it holds."""
        held = [self.hold(bytes([i]) * 2 * LARGE) for i in range(3)]
        markers = [marker(b) for b in held for _ in range(2)]
        limit = control_module.READ_AHEAD_BYTES // CHUNK_SIZE
        taken = []
        at_limit = threading.Event()

        def source():
            yield from markers
            for i in range(20):
                taken.append(i)
                if len(taken) == limit:
                    at_limit.set()
                yield chunk(b'x' * CHUNK_SIZE)

        stream = self.control.reader(source())
        next(stream)
        # The parser is busy with the first block, and takes nothing.
        self.assertTrue(at_limit.wait(LIMIT_SECONDS), 'the held blocks count for the limit')
        rest = 0
        for buffer in stream:
            if buffer.HasField('chunk'):
                rest += 1
            self.assertLessEqual(len(taken), rest + 2 * limit + 1)
        self.assertEqual(rest, 20)
        self.assert_no_thread()


class ABlockThatIsDeletedAfterTheRequest(Base):
    """A message never comes out with an error in its content and no exception."""
    CONTENT = b'text' * 100

    def exchange(self, before, body, memory=True):
        """The bytes `before`, the block with `body`, and `tail`. The block goes away as soon as
        its skip is requested. If `before` is None, a large held block is before it."""
        block_id, blocks, asked = self.hold(self.CONTENT), self.blocks, []

        class Control(StreamControl):
            def request_skip(self, wanted):
                super().request_skip(wanted)
                if wanted == block_id and os.path.exists(blocks + block_id):
                    os.remove(blocks + block_id)
                    asked.append(wanted)

        self.control = Control()
        held = before is None
        content = b'\1' * LARGE if held else before
        first = self.hold(content) if held else None
        outer = hashlib.sha3_256(content + self.CONTENT + b'tail').hexdigest()

        def source():
            yield marker(outer)
            if held:
                yield marker(first)
                yield marker(first)
            else:
                yield chunk(content)
            yield marker(block_id)
            for piece in body:
                yield chunk(piece)
            yield marker(block_id)
            yield chunk(b'tail')
            yield marker(outer)
        try:
            return content + self.CONTENT + b'tail', self.parse(source(), memory)
        finally:
            self.assertEqual(asked, [block_id])
            self.assert_no_thread()

    def test_the_sender_did_not_send_all_of_it(self):
        for before in (None, b'\1' * LARGE, b'small'):
            for body in ([], [self.CONTENT[:40]]):
                for memory in (True, False):
                    with self.subTest(held=before is None, size=len(before or b''),
                                      body=len(body), memory=memory):
                        with self.assertRaises(BlockIdMismatch):
                            self.exchange(before, body, memory)

    def test_the_sender_sent_all_of_it(self):
        for before in (None, b'\1' * LARGE, b'small'):
            with self.subTest(held=before is None, size=len(before or b'')):
                expected, got = self.exchange(before, [self.CONTENT[:40], self.CONTENT[40:]])
                self.assertEqual(got, [expected])

    def test_a_block_that_another_call_stores_during_the_read(self):
        outer = hashlib.sha3_256(b'a' + self.CONTENT + b'end').hexdigest()
        block_id = hashlib.sha3_256(self.CONTENT).hexdigest()

        def source():
            yield marker(outer)
            yield chunk(b'a')
            yield marker(block_id)
            yield chunk(self.CONTENT)
            self.hold(self.CONTENT)
            yield marker(block_id)
            yield chunk(b'end')
            yield marker(outer)
        self.control = StreamControl(enabled=False)
        self.assertEqual(self.parse(source(), True), [b'a' + self.CONTENT + b'end'])

    def test_the_outermost_block(self):
        block_id = self.hold(self.CONTENT)
        blocks = self.blocks

        class Control(StreamControl):
            def request_skip(self, wanted):
                super().request_skip(wanted)
                os.remove(blocks + wanted)

        for body, complete in ((self.CONTENT, True), (self.CONTENT[:40], False)):
            with self.subTest(complete=complete):
                self.hold(self.CONTENT)
                self.control = Control()
                source = iter([marker(block_id), chunk(body), marker(block_id)])
                if complete:
                    self.assertEqual(self.parse(source, True), [self.CONTENT])
                else:
                    with self.assertRaises(BlockIdMismatch):
                        self.parse(source, True)

    def test_a_directory_that_goes_away_during_its_read(self):
        inner = self.hold(self.CONTENT)
        directory = self.blocks + hashlib.sha3_256(b'one' + self.CONTENT + b'two').hexdigest()
        os.makedirs(directory)
        for name, content in (('1', b'one'), ('2', b'two')):
            with open(os.path.join(directory, name), 'wb') as f:
                f.write(content)
        with open(os.path.join(directory, '_.json'), 'w') as f:
            json.dump([1, [inner, []], 2], f)
        block_id = os.path.basename(directory)
        self.assertEqual(b''.join(read_block(block_id)), b'one' + self.CONTENT + b'two')
        pieces = read_block(block_id)
        self.assertEqual(next(pieces), b'one')
        shutil.rmtree(directory)
        with self.assertRaises(FileNotFoundError):
            list(pieces)

    def test_a_file_that_goes_away_after_its_check(self):
        block_id = self.hold(self.CONTENT)
        verify = reader_module._verify_single_file_block

        def verify_and_remove(*args, **options):
            verify(*args, **options)
            os.remove(self.blocks + block_id)
        with mock.patch.object(reader_module, '_verify_single_file_block', verify_and_remove):
            with self.assertRaises(Exception):
                list(read_block(block_id))


class TheParserDoesNotCopy(Base):

    def test_no_copy_of_the_content_for_each_piece(self):
        """A copy of all the content needs a second allocation of that size. This counts the
        pieces with such an allocation."""
        size = 2 * LARGE
        large = self.hold(b'\1' * size)
        small = [self.hold(b'small %d' % i) for i in range(20)]
        pieces = [[marker(b), marker(b), chunk(b'text')] for b in small]
        copies = []
        content = b'\1' * size + b'text' + b''.join(b'small %dtext' % i for i in range(20))
        outer = hashlib.sha3_256(content).hexdigest()

        def source():
            yield marker(outer)
            yield marker(large)
            yield marker(large)
            yield chunk(b'text')
            for piece in pieces:
                before, _ = tracemalloc.get_traced_memory()
                tracemalloc.reset_peak()
                yield from piece
                # The parser asks for the next buffer, so it has all of this piece.
                _, peak = tracemalloc.get_traced_memory()
                copies.append(peak - before > size // 2)
            yield marker(outer)

        tracemalloc.start()
        self.addCleanup(tracemalloc.stop)
        result, = parse_from_buffer(source(), indices={1: bytes}, partitions_message_mode=True)
        self.assertTrue(result == content)
        self.assertEqual(len(copies), len(pieces))
        self.assertEqual(sum(copies), 0)

    def test_no_copy_of_a_message_in_one_piece(self):
        content = b'x' * LARGE

        def source():
            yield buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1))
            yield chunk(content)
            yield buffer_pb2.Buffer(separator=True)

        tracemalloc.start()
        self.addCleanup(tracemalloc.stop)
        result, = parse_from_buffer(source(), indices={1: bytes}, partitions_message_mode=True)
        _, peak = tracemalloc.get_traced_memory()
        self.assertTrue(result == content)
        # `buffer.chunk` gives a copy, and protobuf holds its own outside of tracemalloc.
        self.assertLess(peak, 3 * LARGE // 2)

    def test_the_types_of_a_result(self):
        source = buffer_pb2.Buffer(chunk=b'content')
        for message_field, content in ((bytes, b'\xff\0'), (str, 'año'.encode()),
                                       (buffer_pb2.Buffer, source.SerializeToString())):
            with self.subTest(message_field=message_field):
                result, = parse_from_buffer(
                    iter([chunk(content[:1]), chunk(content[1:])]), indices={1: message_field},
                    partitions_message_mode=True)
                self.assertIs(type(result), message_field)
                self.assertEqual(result, {bytes: content, str: 'año'}.get(message_field, source))


if __name__ == '__main__':
    unittest.main()
