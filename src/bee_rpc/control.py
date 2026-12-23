"""Reverse-direction stream control: telling a peer to stop sending a block.

Block-level deduplication used to save disk and parsing but no bandwidth: a
receiver that already held a block still had the whole block pushed at it and
dropped it on the floor (`save_chunks_to_block`'s drain branch). The missing
half was a way for the receiver to say "I have this one" and for the sender to
act on it mid-stream. `StreamControl` is that channel.

One object per call, shared by the two halves of a party's participation in it:

  * the **parse** side writes into it -- when `parse_from_buffer` meets the start
    marker of a block that `block_exists()` locally, it asks for a skip, which
    becomes a control Buffer queued for the opposite direction;
  * the **serialize** side reads from it -- it interleaves those queued Buffers
    into the stream it is producing, and it consults the set of hashes the peer
    has asked *it* to skip while it emits a block's chunks.

Both halves are touched from different threads (gRPC pulls a request iterator on
its own thread), so the set and the queue are lock-protected.

Nothing here is mandatory. Every entry point that accepts a control object
accepts `None`, which is the pre-existing behaviour exactly: no reverse-direction
markers are produced and none are honoured.
"""

import os
import threading
import time
import typing
from collections import deque

from bee_rpc import buffer_pb2
from bee_rpc.utils import CHUNK_SIZE, Enviroment, locate_block

# How much of the peer's stream waits for the parser at most. The parser takes all of it in
# one turn, so a call holds at most two times this. A marker behind more bytes than that
# waits for the parser.
READ_AHEAD_BYTES = 4 * CHUNK_SIZE
# A chunk of this size keeps the parser busy (hash, write), so a thread reads ahead of it.
# The same is true for the start marker of a block that we hold: the parser reads the block
# from the disk. Such a marker counts as a chunk of the length of the block.
# The exchange between two threads is slow for a small buffer. Thus the thread reads only one
# smaller buffer for each `BYTES_FOR_A_SMALL_BUFFER` of the large chunks that it read, and
# then the parser reads the stream itself again. The cost stays a small part of the work.
LARGE_CHUNK_BYTES = 64 * 1024
BYTES_FOR_A_SMALL_BUFFER = 16 * 1024
# What a buffer counts for besides its chunk, so that a stream of markers has a limit too.
_BUFFER_COST = 1024
# How fast a body goes out (a link of 1 Gbit/s), to compare that time with a wait.
BODY_BYTES_PER_SECOND = 128 * 1024 * 1024


def skip_buffer(block_id: str) -> buffer_pb2.Buffer:
    """The wire form of a skip request.

    `skip` is field 6, distinct from `block` (field 5). A peer built before the
    field existed parses it as an unknown field and ignores it -- which is why
    the carrier also sets an empty `chunk`: with no known field set at all, such
    a peer's `parser_iterator` would fall through to its "no chunk and no head"
    branch and end the iteration early. An empty chunk is instead inert
    everywhere it can land (appended to a buffer, written to a file: zero bytes).
    """
    return buffer_pb2.Buffer(
        skip=buffer_pb2.Buffer.Block(
            hashes=[buffer_pb2.Buffer.Block.Hash(
                type=Enviroment.hash_type,
                value=bytes.fromhex(block_id)
            )]
        ),
        chunk=b''
    )


def skipped_block_id(buffer: buffer_pb2.Buffer) -> typing.Optional[str]:
    if not buffer.HasField('skip'):
        return None
    return _block_id(buffer.skip)


def _block_id(block: buffer_pb2.Buffer.Block) -> typing.Optional[str]:
    for _hash in block.hashes:
        if _hash.type == Enviroment.hash_type:
            return _hash.value.hex()
    return None


def _is_inert(buffer: buffer_pb2.Buffer) -> bool:
    """Whether this Buffer carries nothing but the skip request and its padding."""
    return not (
        buffer.HasField('head') or buffer.HasField('block')
        or (buffer.HasField('separator') and buffer.separator)
        or (buffer.HasField('signal') and buffer.signal)
        or (buffer.HasField('chunk') and len(buffer.chunk) > 0)
    )


def _held_block(block_id: typing.Optional[str]) -> typing.Tuple[bool, int]:
    """Whether we hold the block, and its length.

    The length is 0 for a block that we do not hold, and for a multiblock directory: to get
    that length, all the blocks in it must be examined, which is too slow for each marker.
    """
    if block_id is None:
        return False, 0
    try:
        location = locate_block(block_id)
        if location is not None:
            return True, location.length
        return os.path.isdir(Enviroment.block_dir + block_id), 0
    except Exception:
        return False, 0  # The parser makes the same check and reports the error.


class _ReadAhead:
    """The peer's stream, and the buffers that a thread took from it for the parser.

    The parser or a thread uses the iterator, one at a time.
    """

    def __init__(self, iterator: typing.Iterable) -> None:
        self.source = iterator
        self._iterator = iter(iterator)
        self._changed = threading.Condition()
        self._buffers: typing.Deque[buffer_pb2.Buffer] = deque()
        self._size = 0
        self._running = False   # the parser or a thread uses the iterator
        self._small_left = 0    # how many small buffers the thread can still read
        self.parsing = True     # the parser still wants the buffers
        self._open_blocks: typing.List[str] = []  # at the point that was read
        self._watching = False  # only the skip requests are of interest
        self._ended = False
        self._error: typing.Optional[BaseException] = None

    def start(self) -> bool:
        """True if the caller must start a thread: nobody uses the iterator and it goes on."""
        with self._changed:
            if self._running or self._ended:
                return False
            self._running = True
            return True

    # The thread that reads the stream.

    def wait_for_room(self) -> bool:
        """Wait until the next buffer is wanted. False if the thread must stop."""
        with self._changed:
            while self.parsing and self._size >= READ_AHEAD_BYTES:
                self._changed.wait()
            if self.parsing:
                self._running = self._small_left > 0
                if not self._running:
                    self._changed.notify_all()
            else:
                self._running = self._watching
            return self._running

    def fetch(self) -> typing.Tuple[typing.Optional[buffer_pb2.Buffer], typing.Optional[BaseException]]:
        # The error is caught here, not in the loop of the thread. Thus no frame that is
        # still active is in its traceback, and `parse_from_buffer` can clear all of them.
        try:
            return next(self._iterator), None
        except StopIteration:
            return None, None
        except BaseException as e:
            return None, e

    def opens(self, block: buffer_pb2.Buffer.Block) -> typing.Optional[str]:
        """The id of the block if this marker is the start of it, or None."""
        block_id = _block_id(block)
        if block_id is None:
            return None
        if self._open_blocks and self._open_blocks[-1] == block_id:
            self._open_blocks.pop()
            return None
        self._open_blocks.append(block_id)
        return block_id

    def put(self, buffer: buffer_pb2.Buffer, work: int) -> None:
        """`work`: the number of bytes that the parser must process for `buffer`."""
        with self._changed:
            if self.parsing:
                self._buffers.append(buffer)
                # Only what is in memory, thus not the length of a block that we hold.
                self._size += len(buffer.chunk) + _BUFFER_COST
                self._small_left += (work // BYTES_FOR_A_SMALL_BUFFER
                                     if work >= LARGE_CHUNK_BYTES else -1)
                self._changed.notify_all()

    def end(self, error: typing.Optional[BaseException]) -> None:
        with self._changed:
            self._running, self._ended = False, True
            # A failed call of grpc is its own error. It refers to this object through its
            # traceback, so this object must not refer to the call.
            self.source = self._iterator = None
            self._error = error
            if not self.parsing:
                self._drop_error()
            self._changed.notify_all()

    def _drop_error(self) -> None:
        if self._error is not None:
            self._error.__traceback__ = None
            self._error = None

    # The parser.

    def take(self) -> typing.Optional[typing.Deque[buffer_pb2.Buffer]]:
        """All the buffers that wait, or None at the end of the stream.

        If there are none and no thread reads, the result is empty: the parser must read the
        next buffer itself, and call `was_read` after it.
        """
        with self._changed:
            while self.parsing and not self._buffers and not self._ended:
                if not self._running:
                    self._running = True
                    return deque()
                self._changed.wait()
            if self._buffers:
                buffers, self._buffers = self._buffers, deque()
                self._size = 0
                self._changed.notify_all()
                return buffers
            error, self._error = self._error, None
        if error is None:
            return None
        try:
            raise error
        finally:
            del error

    def was_read(self, work: int) -> bool:
        """The parser read a buffer itself, and must process `work` bytes for it. True if a
        thread must read from now on."""
        with self._changed:
            self._running = self._watching or work >= LARGE_CHUNK_BYTES
            self._small_left = work // BYTES_FOR_A_SMALL_BUFFER
            return self._running

    def stop(self) -> None:
        """The parser needs no more buffers."""
        with self._changed:
            self.parsing = False
            self._drop_error()
            self._buffers.clear()
            self._changed.notify_all()

    def watch(self) -> None:
        self._watching = True
        self.stop()


class StreamControl:

    def __init__(self, enabled: bool = True) -> None:
        self.enabled: bool = enabled
        # Reentrant: a garbage collection can start while a thread holds the lock, and end a
        # dropped `client_grpc` generator of this control. That calls `finish_sending`.
        self._lock = threading.RLock()
        self._skip: typing.Set[str] = set()          # hashes the PEER asked us to skip
        self._asked: typing.Set[str] = set()         # hashes WE have already asked for
        # What the sender knows of the peer: when each start marker went out, and the longest
        # time from one to its skip request (0: there was no request). And how long it waited
        # for requests in this call.
        self._skip_arrived = threading.Condition(self._lock)
        self._marker_sent: typing.Dict[str, float] = {}
        self._answer_time: float = 0.0
        self._waited: float = 0.0
        self._outbound: typing.Deque[buffer_pb2.Buffer] = deque()
        # Notified when a request is queued and by `wake`. The queue and `_woken` are the
        # state, and both change under the lock. Thus no signal is lost.
        self._outbound_changed = threading.Condition(self._lock)
        self._woken = False
        self._sending_done = False
        self._ahead: typing.Optional[_ReadAhead] = None

    # ------------------------------------------------------------------ #
    # Receiver side                                                      #
    # ------------------------------------------------------------------ #

    def request_skip(self, block_id: str) -> None:
        """Ask the peer to stop sending `block_id`; we already hold it."""
        if not self.enabled or not block_id:
            return
        with self._lock:
            if block_id in self._asked:
                # The same block can legitimately appear more than once in a
                # stream. Asking once is enough: the peer's skip set is durable
                # for the life of the call.
                return
            self._asked.add(block_id)
            self._outbound.append(skip_buffer(block_id))
            self._outbound_changed.notify_all()

    # ------------------------------------------------------------------ #
    # Sender side                                                        #
    # ------------------------------------------------------------------ #

    def asked_for(self, block_id: str) -> bool:
        """Whether we asked the peer to skip `block_id` in this call."""
        with self._lock:
            return block_id in self._asked

    def should_skip(self, block_id: typing.Optional[str]) -> bool:
        if not self.enabled or not block_id:
            return False
        with self._lock:
            return block_id in self._skip

    def marker_sent(self, block_id: str) -> None:
        """The start marker of a block goes out now."""
        with self._lock:
            self._marker_sent[block_id] = time.monotonic()

    def await_skip(self, open_blocks: typing.Sequence[str], first_chunk: int) -> None:
        """Give the peer the time to ask for the skip of the last of `open_blocks`, before
        the body of it goes out. A request for one of the others ends the wait too.

        The peer learns of the block from the start marker, and the sender can send
        megabytes before the answer comes back. This waits until the request arrives, or
        until twice the longest time that the peer needed for an answer in this call.

        A wait must not cost more than it can save:
          * a peer that sent no request in this call is not waited for;
          * a wait takes at most the time that the body needs. If the answer needs more than
            that, as on a link with latency, there is no wait;
          * the time of the waits before is subtracted from that. Thus all the waits of a
            call together take at most the time that its largest body needs.

        `first_chunk` is the size of the first chunk, for a block of unknown size.
        """
        if not self._answer_time:
            return
        location = locate_block(open_blocks[-1])
        size = first_chunk if location is None else location.length
        with self._skip_arrived:
            started = now = time.monotonic()
            most = size / BODY_BYTES_PER_SECOND - self._waited
            expected = self._marker_sent.get(open_blocks[-1], now) + self._answer_time
            if expected - now > most:
                return
            end = min(expected + self._answer_time, now + most)
            while now < end and self._skip.isdisjoint(open_blocks):
                self._skip_arrived.wait(end - now)
                now = time.monotonic()
            self._waited += now - started

    def pending_outbound(self) -> typing.List[buffer_pb2.Buffer]:
        """Everything queued right now, without waiting. Called between yields."""
        if not self.enabled:
            return []
        with self._lock:
            if not self._outbound:
                return []
            out = list(self._outbound)
            self._outbound.clear()
        return out

    def next_outbound(self, timeout: typing.Optional[float]) -> typing.Optional[buffer_pb2.Buffer]:
        """Block up to `timeout` seconds (None: no limit) for one queued Buffer, or until `wake`.

        Used by a sender whose own payload is already exhausted but which must
        hold its direction of the stream open -- see `client_grpc`. Only one thread
        at a time can wait here.

        After each return, with or without a Buffer, examine your own condition again.
        One return can stand for a request and for a `wake`, and the next call does not
        return for that `wake`. A disabled control has no requests, so it waits for a
        `wake` or for the timeout.
        """
        with self._outbound_changed:
            self._outbound_changed.wait_for(lambda: self._outbound or self._woken, timeout)
            self._woken = False
            return self._outbound.popleft() if self._outbound else None

    def wake(self) -> None:
        """End the wait of the caller of `next_outbound`, or its next wait if it does not wait now.

        Make the condition of that caller true first, then call this. It can come from any thread.
        """
        with self._outbound_changed:
            self._woken = True
            self._outbound_changed.notify_all()

    def finish_sending(self) -> None:
        """No more of our own output is coming; a holding generator may end."""
        self._sending_done = True
        self.wake()

    def sending_finished(self) -> bool:
        return self._sending_done

    # ------------------------------------------------------------------ #
    # Plumbing                                                           #
    # ------------------------------------------------------------------ #

    def observe(self, buffer: buffer_pb2.Buffer) -> bool:
        """Record a skip request arriving from the peer. True if there was one."""
        if not self.enabled:
            return False
        block_id = skipped_block_id(buffer)
        if block_id is None:
            return False
        with self._lock:
            self._skip.add(block_id)
            sent = self._marker_sent.pop(block_id, None)
            if sent is not None:
                self._answer_time = max(self._answer_time, time.monotonic() - sent)
            self._skip_arrived.notify_all()
        return True

    def reader(self, iterator: typing.Iterator) -> typing.Generator[buffer_pb2.Buffer, None, None]:
        """Pass `iterator` through, picking off skip requests on the way.

        A Buffer that carries nothing but a skip request is consumed here; one
        that also carries payload (nothing produces that today, but the encoding
        allows it) is forwarded with the `skip` field cleared, so that no part of
        the parser ever has to know this field exists.

        After a large chunk, or the start marker of a large block that we hold, a thread
        reads the stream before the parser needs it, up to `READ_AHEAD_BYTES`. The parser
        checks and writes such a chunk, or reads and checks such a block, and that takes
        longer than the sender needs to send the next buffers. Without the thread, the start
        marker of the next block that we hold waits behind that work, and the sender pushes
        that block in the meantime.

        The thread can thus take Buffers that the parser does not use. Do not read `iterator`
        in another place after this.
        """
        if not self.enabled:
            yield from iterator
            return
        ahead = _ReadAhead(iterator)
        self._ahead = ahead
        try:
            while True:
                buffers = ahead.take()
                if buffers is None:
                    return
                if not buffers:
                    buffer, error = ahead.fetch()
                    if buffer is None:
                        ahead.end(error)
                        del error  # Its traceback can refer to this frame.
                        continue
                    wanted = self._pick_off(buffer)
                    work = len(buffer.chunk)
                    if buffer.HasField('block'):
                        # Before the thread starts, so that the requests keep their order.
                        work += self._ask_early(ahead.opens(buffer.block))
                    if ahead.was_read(work):
                        self._start_thread(ahead)
                    if wanted:
                        yield buffer
                    del buffer
                while buffers:
                    yield buffers.popleft()
        finally:
            ahead.stop()

    def _start_thread(self, ahead: _ReadAhead) -> None:
        threading.Thread(target=self._read_loop, args=(ahead,), daemon=True,
                         name='bee-rpc-stream-control').start()

    def _read_loop(self, ahead: _ReadAhead) -> None:
        while ahead.wait_for_room():
            buffer, error = ahead.fetch()
            if buffer is None:
                ahead.end(error)
                del error  # Its traceback can refer to this frame.
                return
            if self._pick_off(buffer):
                work = len(buffer.chunk)
                if ahead.parsing and buffer.HasField('block'):
                    work += self._ask_early(ahead.opens(buffer.block))
                ahead.put(buffer, work)
            del buffer

    def _pick_off(self, buffer: buffer_pb2.Buffer) -> bool:
        """Take the skip request out of a buffer. False if nothing is left for the parser."""
        if self.observe(buffer):
            if _is_inert(buffer):
                return False
            buffer.ClearField('skip')
        return True

    def _ask_early(self, block_id: typing.Optional[str]) -> int:
        """Ask for the skip of a block that we hold as soon as its start marker arrives.

        The parser asks too, when it gets to the marker: a block can arrive earlier in
        the same stream and be stored in the meantime.

        The result is the length of the block, as `_held_block` gives it.
        """
        held, length = _held_block(block_id)
        if held:
            self.request_skip(block_id)
        return length

    def watch(self, iterator: typing.Optional[typing.Iterator] = None) -> None:
        """Keep reading the peer's stream in the background, for skip requests only.

        A server handler has finished parsing its request long before it finishes
        streaming its response, but the client's skip requests arrive during that
        response. Call this once parsing is done and the remaining request
        direction is nobody else's business; it is a daemon thread, so it does
        not keep the process alive, and it swallows the teardown errors a
        cancelled or completed call raises on its request iterator.
        """
        if not self.enabled:
            return
        if iterator is not None and (self._ahead is None or self._ahead.source is not iterator):
            self._ahead = _ReadAhead(iterator)
        if self._ahead is not None:
            self._ahead.watch()
            if self._ahead.start():
                self._start_thread(self._ahead)

    def release(self) -> None:
        """Forget the peer's stream. The call is over, and it must not stay in memory."""
        self._ahead = None
