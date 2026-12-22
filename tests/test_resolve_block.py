#!/usr/bin/env python3
"""A block that is a range of a file of the application, not a file in block_dir.

Each block here is a range in the middle of a larger file, and only
`Enviroment.resolve_block` knows it. The results must be the same as with a file in
the block directory. After each test, the file of the application has the same bytes,
and the block directory has no copy.

Run:  python -m pytest tests/test_resolve_block.py
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import grpc

from bee_rpc import block_builder, buffer_pb2
from bee_rpc import reader as reader_module
from bee_rpc.block_driver import generate_wbp_file
from bee_rpc.block_splitter import direct_content_size, split_block
from bee_rpc.client import client_grpc, copy_block_if_exists, copy_to_block_dir, \
    move_to_block_dir, parse_from_buffer
from bee_rpc.reader import block_exists, read_block, read_file_by_chunks, read_from_registry, \
    read_multiblock_directory
from bee_rpc.utils import BlockLocation, CHUNK_SIZE, Enviroment, METADATA_FILE_NAME, \
    WITHOUT_BLOCK_POINTERS_FILE_NAME, block_pointer, entries_of_multiblock_directory, \
    expanded_starts, get_expanded_block_length, get_varint_at_position, getsize, locate_block, \
    modify_env, seek_expanded_position

from tests.wire_harness import Counter, FULL_METHOD

HEADER = b'header of the application' * 5
TRAILER = b'trailer of the application' * 7


def _id(data: bytes) -> str:
    return hashlib.sha3_256(data).hexdigest()


def _read(path: str) -> bytes:
    with open(path, 'rb') as f:
        return f.read()


def _tree(directory: str) -> dict:
    return {name: _read(os.path.join(directory, name)) for name in os.listdir(directory)}


class ResolveBlockBase(unittest.TestCase):

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='resolve-block-')
        self.addCleanup(shutil.rmtree, self.root, True)
        self.addCleanup(modify_env, block_depth=1)
        self.addCleanup(setattr, Enviroment, 'resolve_block', None)
        self.locations = {}
        self.calls = []
        self.app_files = {}
        self.resolved_dir = self._store('resolved')
        self.plain_dir = self._store('plain')
        self._use_resolved()

    def tearDown(self):
        for path, (content, stat) in self.app_files.items():
            self.assertEqual(_read(path), content, 'the library changed the file')
            now = os.stat(path)
            self.assertEqual((now.st_ino, now.st_mtime_ns), (stat.st_ino, stat.st_mtime_ns))
        for block_id in self.locations:
            self.assertFalse(os.path.exists(self.resolved_dir + block_id), 'a copy of the block')
        # No temporary form of a block stays either.
        self.assertEqual([n for n in os.listdir(self.resolved_dir) if '.' in n], [])

    def _store(self, name: str) -> str:
        path = os.path.join(self.root, name) + os.sep
        os.makedirs(path)
        return path

    def _resolve(self, block_id: str):
        self.calls.append(block_id)
        return self.locations.get(block_id)

    def _use_resolved(self):
        modify_env(cache_dir=self.root + os.sep, block_dir=self.resolved_dir,
                   resolve_block=self._resolve)

    def _use_plain(self):
        """The reference: the same blocks as files in a block directory, no function."""
        modify_env(cache_dir=self.root + os.sep, block_dir=self.plain_dir)
        Enviroment.resolve_block = None

    def _app_block(self, data: bytes, block_id: str = None) -> str:
        """Put `data` in the middle of a file of the application, and also in the
        block directory of the reference."""
        block_id = block_id or _id(data)
        path = os.path.join(self.root, 'app-%d' % len(self.app_files))
        with open(path, 'wb') as f:
            f.write(HEADER + data + TRAILER)
        self.app_files[path] = (HEADER + data + TRAILER, os.stat(path))
        self.locations[block_id] = BlockLocation(path, len(HEADER), len(data))
        with open(self.plain_dir + block_id, 'wb') as f:
            f.write(data)
        return block_id

    @staticmethod
    def _object(*block_ids: str) -> buffer_pb2.Buffer:
        message = buffer_pb2.Buffer()
        for block_id in block_ids:
            message.block.hashes.add(type=b'between').value = \
                block_pointer(block_id).SerializeToString()
        return message

    def _build(self, *block_ids: str):
        return block_builder.build_multiblock(
            self._object(*block_ids), blocks=[bytes.fromhex(b) for b in block_ids])

    def _in_both(self, function):
        """What `function` gives with the blocks resolved, and with them stored."""
        self._use_resolved()
        resolved = function()
        self._use_plain()
        plain = function()
        self._use_resolved()
        return resolved, plain


class ResolvedBlock(ResolveBlockBase):

    def test_a_resolved_block_exists_and_has_its_bytes_and_its_length(self):
        for data in (b'', b'a', os.urandom(CHUNK_SIZE), os.urandom(2 * CHUNK_SIZE + 11)):
            block_id = self._app_block(data)
            self.assertIs(block_exists(block_id), True)
            self.assertEqual(block_exists(block_id, is_dir=True), (True, False))
            self.assertEqual(locate_block(block_id), self.locations[block_id])
            self.assertEqual(b''.join(read_block(block_id)), data)
            self.assertEqual(block_builder.get_block_length(block_id), len(data))
            self.assertEqual(get_expanded_block_length(block_id), len(data))
            self.assertEqual(direct_content_size(block_id), len(data))

    def test_an_unknown_block_does_not_exist(self):
        unknown = _id(b'unknown')
        self.assertIs(block_exists(unknown), False)
        self.assertEqual(block_exists(unknown, is_dir=True), (False, False))
        self.assertIsNone(locate_block(unknown))
        with self.assertRaises(Exception):
            list(read_block(unknown))
        with self.assertRaises(Exception):
            block_builder.get_block_length(unknown)

    def test_the_block_directory_is_first(self):
        self._app_block(b'x' * 50)
        file_id = _id(b'stored')
        with open(self.resolved_dir + file_id, 'wb') as f:
            f.write(b'stored')
        dir_id, directory = self._build(*self.locations)
        shutil.move(directory.rstrip(os.sep), self.resolved_dir + dir_id.hex())
        self.calls.clear()

        for block_id in (file_id, dir_id.hex()):
            block_exists(block_id)
            block_exists(block_id, is_dir=True)
            locate_block(block_id)
            list(read_block(block_id))
            block_builder.get_block_length(block_id)
            direct_content_size(block_id)
            split_block(block_id, buffer_pb2.Buffer, lambda field, length: True)
        self.assertEqual(locate_block(file_id), BlockLocation(self.resolved_dir + file_id, 0, 6))
        self.assertIsNone(locate_block(dir_id.hex()))
        self.assertNotIn(file_id, self.calls)
        self.assertNotIn(dir_id.hex(), self.calls)

    def test_modify_env_for_another_option_keeps_the_function(self):
        block_id = self._app_block(b'y' * 20)
        modify_env(block_depth=3)
        modify_env(cache_dir=self.root + os.sep)
        self.assertEqual(Enviroment.resolve_block, self._resolve)
        self.assertTrue(block_exists(block_id))

    def test_read_file_by_chunks_reads_only_the_range(self):
        path = os.path.join(self.root, 'file')
        data = os.urandom(3 * CHUNK_SIZE)
        with open(path, 'wb') as f:
            f.write(data)
        for offset, length in ((0, None), (7, None), (7, 0), (7, 5), (9, 2 * CHUNK_SIZE + 1)):
            end = None if length is None else offset + length
            self.assertEqual(b''.join(read_file_by_chunks(path, offset=offset, length=length)),
                             data[offset:end])

    def test_nothing_writes_a_block_that_is_resolved(self):
        data = os.urandom(5000)
        block_id = self._app_block(data)
        source = os.path.join(self.root, 'source')
        with open(source, 'wb') as f:
            f.write(data)
        self.assertFalse(move_to_block_dir(block_id, source))
        self.assertFalse(copy_to_block_dir(block_id, source))
        for copy in (True, False):
            self.assertEqual(block_builder.create_block(source, copy=copy)[0].hex(), block_id)
        self.assertEqual(_read(source), data)
        self.assertEqual(os.listdir(self.resolved_dir), [])

        destination = os.path.join(self.root, 'destination')
        self.assertTrue(copy_block_if_exists(
            block_pointer(block_id).SerializeToString(), destination))
        self.assertEqual(_read(destination), data)

    def test_a_resolved_block_is_not_split(self):
        block_id = self._app_block(buffer_pb2.Buffer(chunk=b'z' * 9000).SerializeToString())
        self.assertFalse(split_block(block_id, buffer_pb2.Buffer,
                                     lambda field, length: True, limit=100))
        self.assertEqual(os.listdir(self.resolved_dir), [])


class ResolvedBlockInAnObject(ResolveBlockBase):

    def test_build_multiblock_gives_the_same_object(self):
        # 0xff cannot be parsed as a message. `get_recursive_block_length` parses each block.
        a, b = self._app_block(os.urandom(CHUNK_SIZE + 300)), self._app_block(b'\xff' * 200)
        for blocks in ((a,), (a, b), (b, a, b)):
            for build in (block_builder.build_multiblock, block_builder.build_multiblock_fractal):
                (id_1, dir_1), (id_2, dir_2) = self._in_both(lambda: build(
                    self._object(*blocks), blocks=[bytes.fromhex(x) for x in blocks]))
                self.assertEqual(id_1, id_2)
                self.assertEqual(_tree(dir_1), _tree(dir_2))

    def _nested(self):
        """outer -> [inner, a], inner -> [a, b]. `a` and `b` are resolved; `inner` is a
        directory in both block directories."""
        a, b = self._app_block(os.urandom(CHUNK_SIZE + 300)), self._app_block(b'b' * 200)

        def build():
            inner_id, inner = self._build(a, b)
            shutil.move(inner.rstrip(os.sep), Enviroment.block_dir + inner_id.hex())
            return inner_id.hex(), self._build(inner_id.hex(), a)

        (inner_1, outer_1), (inner_2, outer_2) = self._in_both(build)
        self.assertEqual(inner_1, inner_2)
        self.assertEqual(outer_1[0], outer_2[0])
        return a, b, inner_1, outer_1[0], outer_1[1]

    def test_a_directory_that_names_a_resolved_block_is_read_measured_and_sent(self):
        a, _, inner, outer_id, outer = self._nested()

        for depth in (1, 8):
            modify_env(block_depth=depth)
            sent, reference = self._in_both(
                lambda: [m.SerializeToString() for m in read_from_registry(outer)])
            self.assertEqual(sent, reference)

        content = b''.join(read_multiblock_directory(outer, ignore_blocks=True))
        self.assertEqual(_id(content), outer_id.hex())
        self.assertEqual(getsize(outer), len(content))
        self.assertEqual(_id(b''.join(read_block(inner))), inner)

        # Each position of the expansion, also the ones inside a resolved block.
        entries = entries_of_multiblock_directory(outer)
        self.assertIn(self.locations[a], entries)
        self.assertEqual(expanded_starts(entries)[-1], len(content))
        for position in range(0, len(content), 997):
            path, offset = seek_expanded_position(position, entries)
            with open(path, 'rb') as f:
                f.seek(offset)
                self.assertEqual(f.read(1), content[position:position + 1])

    def test_generate_wbp_file_gives_the_same_file(self):
        _, _, inner, _, outer = self._nested()
        for directory in (outer, self.resolved_dir + inner):
            wbp = os.path.join(directory, WITHOUT_BLOCK_POINTERS_FILE_NAME)
            from_builder = _read(wbp)
            for inherited in (None, (Enviroment.hash_type,)):
                def generate():
                    os.remove(wbp)
                    generate_wbp_file(directory.rstrip(os.sep), inherited=inherited)
                    return _read(wbp)
                resolved, plain = self._in_both(generate)
                self.assertEqual(resolved, plain)
                if inherited is None:
                    self.assertEqual(resolved, from_builder)

    def test_a_directory_block_with_a_resolved_block_can_be_split(self):
        """The directory is in block_dir, so it can change. The block that it names cannot."""
        leaf = self._app_block(b'l' * 300)
        message = self._object(leaf)
        message.chunk = b'c' * 5000
        object_id, directory = block_builder.build_multiblock(message, [bytes.fromhex(leaf)])
        shutil.move(directory.rstrip(os.sep), self.resolved_dir + object_id.hex())
        self.assertTrue(split_block(
            object_id.hex(), buffer_pb2.Buffer,
            lambda field, length: field.name in ('chunk', 'value'), limit=1000))
        with open(self.resolved_dir + object_id.hex() + '/' + METADATA_FILE_NAME) as f:
            self.assertIn(leaf, [e[0] for e in json.load(f) if isinstance(e, list)])
        self.assertEqual(_id(b''.join(read_block(object_id.hex()))), object_id.hex())


class RefusedRange(ResolveBlockBase):

    def _refused(self, block_id: str):
        got = []
        with self.assertRaises(Exception):
            for piece in read_block(block_id):
                got.append(piece)
        self.assertEqual(got, [])

    def test_a_range_that_does_not_match_gives_no_byte(self):
        data = os.urandom(CHUNK_SIZE + 10)
        block_id = self._app_block(data)
        path, offset, length = self.locations[block_id]
        for wrong in (
                BlockLocation(path, offset + 1, length),
                BlockLocation(path, offset, length - 1),
                BlockLocation(path, offset, length + 1),
                BlockLocation(path, 0, length),
                BlockLocation(path, offset, 0),
                BlockLocation(path, offset, -1),
                BlockLocation(path, -1, length),
                BlockLocation(path, 10 ** 9, length),
                BlockLocation(path + '-not-there', offset, length),
        ):
            with self.subTest(wrong=wrong):
                self.locations[block_id] = wrong
                self._refused(block_id)

    def test_a_range_past_the_end_of_the_file_is_refused(self):
        """The bytes that are there have the correct hash, but the length is wrong."""
        block_id = _id(TRAILER)
        self._app_block(b'd' * 10)
        (path, offset, length), = self.locations.values()
        self.locations[block_id] = BlockLocation(path, offset + length, len(TRAILER) + 5)
        self._refused(block_id)

    def test_the_error_gives_the_length_of_the_range(self):
        block_id = self._app_block(b'e' * 321, block_id=_id(b'other'))
        with self.assertRaisesRegex(Exception, r'\b321 bytes'):
            list(read_block(block_id))

    def test_no_byte_of_a_wrong_range_goes_in_the_stream(self):
        wrong = b'w' * 5000
        block_id = self._app_block(wrong, block_id=_id(b'other'))
        directory = self._store('object')
        for part in ('1', '2'):
            with open(directory + part, 'wb') as f:
                f.write(b'part')
        with open(directory + METADATA_FILE_NAME, 'w') as f:
            json.dump([1, [block_id, [1]], 2], f)
        chunks = []
        with self.assertRaises(Exception):
            for message in read_from_registry(directory):
                chunks.append(message.chunk)
        self.assertEqual(b''.join(chunks), b'part')

    def test_no_object_id_comes_from_a_wrong_range(self):
        block_id = self._app_block(b'w' * 5000, block_id=_id(b'other'))
        for build in (block_builder.build_multiblock, block_builder.build_multiblock_fractal):
            with self.assertRaisesRegex(Exception, 'hash mismatch'):
                build(self._object(block_id), blocks=[bytes.fromhex(block_id)])

    def _replaced_after(self, pieces: int, new: bytes):
        """Read a block of three pieces, and replace the file after `pieces` of them."""
        data = os.urandom(3 * CHUNK_SIZE)
        block_id = self._app_block(data)
        path = self.locations[block_id].path
        self.app_files.clear()
        real = reader_module.read_file_by_chunks

        def replace():
            with open(path, 'r+b') as f:
                f.truncate(0)
                f.write(new)

        def racing(*args, **kwargs):
            if pieces == 0:
                replace()
            for count, piece in enumerate(real(*args, **kwargs), start=1):
                yield piece
                if count == pieces:
                    replace()

        got = []
        with mock.patch.object(reader_module, 'read_file_by_chunks', racing):
            with self.assertRaises(Exception):
                for piece in read_block(block_id):
                    got.append(piece)
        self.assertLess(len(got), 3)
        self.assertEqual(b''.join(got), data[:len(got) * CHUNK_SIZE])

    def test_a_file_that_changes_after_the_check_gives_no_wrong_byte(self):
        for pieces in (0, 1):
            for new in (b'', os.urandom(4 * CHUNK_SIZE)):
                self._replaced_after(pieces, new)


class TwoPeers(ResolveBlockBase):
    """The sender is another process (tests/peer_sender.py) with a store of its own."""
    SIZE = 8 * 1024 * 1024

    def setUp(self):
        super().setUp()
        self.payload = os.urandom(self.SIZE)
        self.block_id = self._app_block(self.payload)
        self.message = buffer_pb2.Buffer(chunk=block_pointer(self.block_id).SerializeToString())

    def _exchange(self, sender_resolves: bool, message_mode: bool):
        """Send the object to this process, which is the receiver."""
        _, directory = block_builder.build_multiblock(self.message, [bytes.fromhex(self.block_id)])
        sender_dir = self._store('sender') if sender_resolves else self.plain_dir
        arguments = [self._store('sender-cache'), sender_dir, '1', directory]
        if sender_resolves:
            arguments.append(os.path.join(self.root, 'locations.json'))
            with open(arguments[-1], 'w') as f:
                json.dump(self.locations, f)
        env = dict(os.environ)
        env['PYTHONPATH'] = os.pathsep.join(
            [os.path.join(os.path.dirname(__file__), '..', 'src')] + sys.path)
        peer = subprocess.Popen(
            [sys.executable, os.path.join(os.path.dirname(__file__), 'peer_sender.py')] + arguments,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, text=True)
        self.addCleanup(peer.stdout.close)
        self.addCleanup(peer.wait, 10)
        self.addCleanup(peer.stdin.close)
        port = int(peer.stdout.readline())

        received, sent = Counter('received'), Counter('sent')
        channel = grpc.insecure_channel('127.0.0.1:%d' % port)
        self.addCleanup(channel.close)
        raw = channel.stream_stream(
            FULL_METHOD,
            request_serializer=buffer_pb2.Buffer.SerializeToString,
            response_deserializer=buffer_pb2.Buffer.FromString)
        if sender_resolves:  # The receiver does not have the block.
            Enviroment.resolve_block = None
        result, = client_grpc(
            method=lambda it, timeout=None: received.wrap(raw(sent.wrap(it), timeout=timeout)),
            indices_parser={1: buffer_pb2.Buffer},
            partitions_message_mode_parser=message_mode,
            block_skip=True)
        if sender_resolves:
            self.assertEqual(os.listdir(sender_dir), [])
        return result, directory, received, sent

    def test_the_receiver_asks_to_skip_a_block_that_it_resolves(self):
        for message_mode in (True, False):
            with self.subTest(message_mode=message_mode):
                result, directory, received, sent = self._exchange(False, message_mode)
                self.assertEqual(sent.skip_markers, 1)
                self.assertLess(received.chunk_bytes, self.SIZE // 2, repr(received))
                if message_mode:
                    self.assertEqual(result.chunk, self.payload)
                else:
                    self.assertEqual(_tree(result.dir), _tree(directory))
                self.assertEqual(os.listdir(self.resolved_dir), [])
            shutil.rmtree(os.path.join(self.root, 'sender-cache'))

    def test_the_sender_sends_the_bytes_of_a_block_that_it_resolves(self):
        result, directory, received, sent = self._exchange(True, False)
        self.assertEqual(sent.skip_markers, 0)
        self.assertGreaterEqual(received.chunk_bytes, self.SIZE)
        self.assertEqual(_tree(result.dir), _tree(directory))
        stored = self.resolved_dir + self.block_id
        self.assertEqual(_read(stored), self.payload)
        os.remove(stored)  # The receiver had no other source: this copy is correct.


class DrainedBlock(ResolveBlockBase):

    def test_a_directory_block_around_a_resolved_block_is_stored_and_checked(self):
        """The sender ignores the skip signal. The receiver drops the body of the
        resolved block, but uses its bytes to check the block around it."""
        leaf = self._app_block(os.urandom(CHUNK_SIZE + 5))
        self._use_plain()
        inner_id, inner = self._build(leaf)
        shutil.move(inner.rstrip(os.sep), self.plain_dir + inner_id.hex())
        _, outer = self._build(inner_id.hex())
        modify_env(block_depth=8)
        stream = list(read_from_registry(outer)) + [buffer_pb2.Buffer(separator=True)]

        self._use_resolved()
        result, = parse_from_buffer(iter(stream), indices={1: buffer_pb2.Buffer})
        self.assertEqual(_tree(result.dir), _tree(outer))
        self.assertEqual(os.listdir(self.resolved_dir), [inner_id.hex()])
        stored, reference = _tree(self.resolved_dir + inner_id.hex()), \
            _tree(self.plain_dir + inner_id.hex())
        for tree in (stored, reference):  # A nested block omits its hash types.
            tree.pop(WITHOUT_BLOCK_POINTERS_FILE_NAME)
        self.assertEqual(stored, reference)
        self.assertEqual(_id(b''.join(read_block(inner_id.hex()))), inner_id.hex())


if __name__ == '__main__':
    unittest.main()
