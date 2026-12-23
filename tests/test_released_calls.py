#!/usr/bin/env python3
"""A call that ends early leaves nothing behind, without a garbage collection.

Two reference cycles kept a call in memory until the next collection: the traceback of a
failed call, which refers to the content that was read so far, and the parser of a generator
that the caller dropped, which kept the call open on the server.

The automatic collector is off in these tests, and they check references and events. They use
a time limit only to fail.

Run:  python -m pytest tests/test_released_calls.py
"""
import gc
import os
import shutil
import tempfile
import threading
import time
import unittest
import weakref

import grpc

from bee_rpc import buffer_pb2
from bee_rpc.client import client_grpc, parse_from_buffer, serialize_to_buffer
from bee_rpc.control import StreamControl
from bee_rpc.utils import modify_env

from tests.wire_harness import FULL_METHOD, METHOD, SERVICE

LIMIT_SECONDS = 20


class FailedCall(Exception):
    """Like the call object of grpc: it is the iterator, and it raises itself."""

    def __init__(self, buffers):
        super().__init__('the call failed')
        self._buffers = iter(buffers)

    def __iter__(self):
        return self

    def __next__(self):
        for buffer in self._buffers:
            return buffer
        raise self



class Base(unittest.TestCase):

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='released-calls-')
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, 'blocks') + os.sep
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks)
        if gc.isenabled():
            self.addCleanup(gc.enable)
        gc.collect()
        gc.disable()

    def assert_released(self, reference, message):
        # A thread (of grpc or of `StreamControl`) can need a moment to end.
        end = time.monotonic() + LIMIT_SECONDS
        while reference() is not None and time.monotonic() < end:
            time.sleep(0.01)
        self.assertIsNone(reference(), message)


class FailedCallTest(Base):

    def _failed_call(self):
        call = FailedCall([buffer_pb2.Buffer(chunk=b'x' * 1000)])
        self.reference = weakref.ref(call)
        return call

    def _fail(self, **options):
        # No variable here refers to the call: this frame is in its traceback too. And no
        # `assertRaises`: it clears the frames of the traceback itself.
        try:
            list(parse_from_buffer(self._failed_call(), indices={1: buffer_pb2.Buffer}, **options))
        except FailedCall:
            return
        self.fail('the call did not fail')

    def test_the_parser_releases_a_call_that_raises_itself(self):
        for mode in (True, False):
            for control in (None, StreamControl()):
                with self.subTest(memory_mode=mode, control=control is not None):
                    self._fail(partitions_message_mode=mode, control=control)
                    self.assert_released(self.reference, 'the failed call is still in memory')

    def test_an_error_still_has_its_traceback(self):
        def broken():
            yield buffer_pb2.Buffer(chunk=b'x')
            raise ValueError('broken')

        for control in (None, StreamControl()):
            with self.subTest(control=control is not None):
                try:
                    list(parse_from_buffer(broken(), indices={1: buffer_pb2.Buffer},
                                           partitions_message_mode=True, control=control))
                except ValueError as e:
                    names = []
                    tb = e.__traceback__
                    while tb is not None:
                        names.append(tb.tb_frame.f_code.co_name)
                        tb = tb.tb_next
                self.assertIn('broken', names)


class Server(Base):
    """A real server, and a real call object in the hands of `client_grpc`."""

    def serve(self, handler):
        from concurrent.futures import ThreadPoolExecutor
        server = grpc.server(ThreadPoolExecutor(max_workers=16))
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(SERVICE, {
            METHOD: grpc.stream_stream_rpc_method_handler(
                handler, request_deserializer=buffer_pb2.Buffer.FromString,
                response_serializer=buffer_pb2.Buffer.SerializeToString)}),))
        port = server.add_insecure_port('127.0.0.1:0')
        server.start()
        self.addCleanup(server.stop, None)
        channel = grpc.insecure_channel('127.0.0.1:%d' % port)
        self.addCleanup(channel.close)
        raw = channel.stream_stream(
            FULL_METHOD, request_serializer=buffer_pb2.Buffer.SerializeToString,
            response_deserializer=buffer_pb2.Buffer.FromString)
        self.calls = []

        def method(requests, timeout=None):
            call = raw(requests, timeout=timeout)
            self.calls.append(weakref.ref(call))
            return call
        return method

    def call(self, method, block_skip):
        return client_grpc(method=method, indices_parser={1: buffer_pb2.Buffer},
                           partitions_message_mode_parser=True, block_skip=block_skip)

    def test_a_failed_call_is_released(self):
        def handler(request_iterator, context):
            yield buffer_pb2.Buffer(chunk=b'x' * 100_000)
            context.abort(grpc.StatusCode.INTERNAL, 'on purpose')

        method = self.serve(handler)
        for block_skip in (False, True):
            with self.subTest(block_skip=block_skip):
                try:
                    list(self.call(method, block_skip))
                    self.fail('the call did not fail')
                except grpc.RpcError as e:
                    self.assertEqual(e.code(), grpc.StatusCode.INTERNAL)
                self.assert_released(self.calls[-1], 'the failed call is still in memory')

    def test_a_dropped_generator_cancels_its_call(self):
        ended = []

        def handler(request_iterator, context):
            end = threading.Event()
            ended.append(end)
            context.add_callback(end.set)
            yield from serialize_to_buffer(iter([buffer_pb2.Buffer(chunk=b'answer')]),
                                           indices={1: buffer_pb2.Buffer})
            # Only the end of the call from the side of the client ends this handler.
            end.wait(2 * LIMIT_SECONDS)

        method = self.serve(handler)
        for block_skip in (False, True):
            for close in (False, True):
                with self.subTest(block_skip=block_skip, close=close):
                    responses = self.call(method, block_skip)
                    self.assertEqual(next(responses).chunk, b'answer')
                    call = self.calls[-1]()
                    if close:
                        responses.close()
                    else:
                        del responses
                    # At once: not when the last reference to the call goes away.
                    self.assertTrue(call.cancelled(), 'the call is still open')
                    del call
                    self.assertTrue(ended[-1].wait(LIMIT_SECONDS),
                                    'the call is still open on the server')
                    self.assert_released(self.calls[-1], 'the call is still in memory')

    def test_a_dropped_generator_ends_a_call_that_an_interceptor_wraps(self):
        # The interceptor gives a generator, which has no `cancel`.
        ended = threading.Event()

        def handler(request_iterator, context):
            context.add_callback(ended.set)
            yield from serialize_to_buffer(iter([buffer_pb2.Buffer(chunk=b'answer')]),
                                           indices={1: buffer_pb2.Buffer})
            ended.wait(2 * LIMIT_SECONDS)

        method = self.serve(handler)

        def wrapped(requests, timeout=None):
            yield from method(requests, timeout=timeout)

        for block_skip in (False, True):
            with self.subTest(block_skip=block_skip):
                ended.clear()
                responses = self.call(wrapped, block_skip)
                self.assertEqual(next(responses).chunk, b'answer')
                responses.close()
                self.assertTrue(ended.wait(LIMIT_SECONDS), 'the call is still open on the server')

    def test_a_complete_call_is_not_cancelled(self):
        def handler(request_iterator, context):
            yield from serialize_to_buffer(iter([buffer_pb2.Buffer(chunk=b'answer')]),
                                           indices={1: buffer_pb2.Buffer})

        method = self.serve(handler)
        for block_skip in (False, True):
            with self.subTest(block_skip=block_skip):
                kept = []

                def keep(requests, timeout=None):
                    kept.append(method(requests, timeout=timeout))
                    return kept[-1]

                self.assertEqual(len(list(self.call(keep, block_skip))), 1)
                self.assertFalse(kept[0].cancelled())
                self.assertEqual(kept[0].code(), grpc.StatusCode.OK)


if __name__ == '__main__':
    unittest.main()
