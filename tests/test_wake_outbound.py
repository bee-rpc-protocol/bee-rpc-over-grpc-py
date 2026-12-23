#!/usr/bin/env python3
"""A caller of `StreamControl.next_outbound` waits for a request or for the end of its own work.

The tests use a time limit only to fail. They do not depend on speed.

Run:  python -m pytest tests/test_wake_outbound.py
"""
import threading
import time
import unittest
from unittest import mock

from bee_rpc import control as control_module
from bee_rpc.control import StreamControl, skipped_block_id

LIMIT_SECONDS = 20
Lock = threading.Lock  # A test puts another class in its place.


def block(number):
    return '%064x' % number


class LockWithAStep:
    """A lock that runs `after_release` one time, just after a `with` block releases it."""

    def __init__(self):
        self._lock = Lock()
        self.acquire, self.release = self._lock.acquire, self._lock.release
        self.after_release = None

    def __enter__(self):
        return self._lock.__enter__()

    def __exit__(self, *args):
        self._lock.__exit__(*args)
        step, self.after_release = self.after_release, None
        if step:
            step()


class Base(unittest.TestCase):

    def setUp(self):
        self.control = StreamControl()

    def next(self, control=None, timeout=LIMIT_SECONDS):
        """The next request. It fails if only the time limit ended the wait."""
        started = time.monotonic()
        buffer = (control or self.control).next_outbound(timeout)
        self.assertLess(time.monotonic() - started, LIMIT_SECONDS, 'nothing ended the wait')
        return None if buffer is None else skipped_block_id(buffer)

    def when_it_waits(self, control, action):
        """Run `action` in a thread when the caller of `control` waits."""
        def run():
            end = time.monotonic() + LIMIT_SECONDS
            # `Condition` puts a waiter in this queue while it holds the lock.
            while not control._outbound_changed._waiters and time.monotonic() < end:
                time.sleep(0.001)
            action()
        thread = threading.Thread(target=run)
        thread.start()
        self.addCleanup(thread.join)


class Wake(Base):

    def test_a_wake_before_the_wait(self):
        self.control.wake()
        self.assertIsNone(self.next())

    def test_a_wake_during_the_wait(self):
        self.when_it_waits(self.control, self.control.wake)
        self.assertIsNone(self.next())

    def test_a_wake_during_a_wait_with_no_limit(self):
        self.when_it_waits(self.control, self.control.wake)
        self.assertIsNone(self.next(timeout=None))

    def test_a_request_during_the_wait(self):
        self.when_it_waits(self.control, lambda: self.control.request_skip(block(1)))
        self.assertEqual(self.next(), block(1))

    def test_a_wake_and_a_request_are_one_return(self):
        for first, second in ((self.control.wake, lambda: self.control.request_skip(block(1))),
                              (lambda: self.control.request_skip(block(2)), self.control.wake)):
            first()
            second()
            self.assertIsNotNone(self.next())
            self.assertIsNone(self.control.next_outbound(0))

    def test_a_wake_does_not_drop_the_other_requests(self):
        for i in range(3):
            self.control.request_skip(block(i))
        self.control.wake()
        self.assertEqual([self.next() for _ in range(3)], [block(i) for i in range(3)])

    def test_pending_outbound_does_not_use_the_wake(self):
        self.control.request_skip(block(1))
        self.control.wake()
        self.assertEqual(len(self.control.pending_outbound()), 1)
        self.assertIsNone(self.next())

    def test_one_wake_ends_one_wait(self):
        self.control.wake()
        self.next()
        self.assertFalse(self.control._woken)

    def test_the_end_of_the_sending_wakes_the_caller(self):
        self.control.finish_sending()
        self.assertIsNone(self.next())

    def test_a_disabled_control_waits_and_can_be_woken(self):
        control = StreamControl(enabled=False)
        self.when_it_waits(control, control.wake)
        self.assertIsNone(self.next(control))
        # The caller waited, so its loop does not use a full CPU.
        with mock.patch.object(control._outbound_changed, 'wait', return_value=False) as wait:
            self.assertIsNone(control.next_outbound(LIMIT_SECONDS))
        wait.assert_called()


class FinishInTheLock(Base):

    def test_a_collection_that_ends_the_generator_does_not_block_the_thread(self):
        # The collection runs `finish_sending` on a thread that already holds the lock.
        def finish():
            with self.control._lock:
                self.control.finish_sending()

        thread = threading.Thread(target=finish, daemon=True)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive(), 'the thread blocked on its own lock')
        self.assertTrue(self.control.sending_finished())
        self.assertIsNone(self.next())


class NoLostRequest(Base):

    def setUp(self):
        with mock.patch.object(control_module.threading, 'RLock', LockWithAStep):
            self.control = StreamControl()

    def test_a_request_just_after_next_outbound_finds_the_queue_empty(self):
        self.control.finish_sending()
        self.control._lock.after_release = lambda: self.control.request_skip(block(1))
        self.assertIsNone(self.control.next_outbound(LIMIT_SECONDS))
        self.assertEqual(self.next(), block(1))

    def test_a_request_just_after_pending_outbound_empties_the_queue(self):
        self.control.request_skip(block(1))
        self.control._lock.after_release = lambda: self.control.request_skip(block(2))
        self.assertEqual(len(self.control.pending_outbound()), 1)
        self.assertEqual(self.next(), block(2))

    def test_many_threads(self):
        control, threads, each = StreamControl(), 16, 200

        def ask(first):
            for i in range(first, first + each):
                control.request_skip(block(i))
                control.wake()

        workers = [threading.Thread(target=ask, args=(n * each,)) for n in range(threads)]
        for worker in workers:
            worker.start()
        self.addCleanup(lambda: [worker.join() for worker in workers])
        received = []
        while len(received) < threads * each:
            request = self.next(control)
            if request is not None:
                received.append(request)
        self.assertEqual(sorted(received), [block(i) for i in range(threads * each)])


if __name__ == '__main__':
    unittest.main()
