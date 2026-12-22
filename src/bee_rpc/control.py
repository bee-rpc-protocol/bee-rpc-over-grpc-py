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

import threading
import time
import typing
from collections import deque

from bee_rpc import buffer_pb2
from bee_rpc.reader import block_exists
from bee_rpc.utils import CHUNK_SIZE, Enviroment

# How much of the peer's stream waits for the parser at most. The parser takes all of it in
# one turn, so a call holds at most two times this. A marker behind more bytes than that
# waits for the parser.
READ_AHEAD_BYTES = 4 * CHUNK_SIZE
# What a buffer counts for besides its chunk, so that a stream of markers has a limit too.
_BUFFER_COST = 1024
# The longest time that a sender waits for one skip request, in seconds.
MAX_SKIP_WAIT = 1.0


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


class _ReadAhead:
    """The buffers that a thread took from the peer's stream and the parser did not read yet."""

    def __init__(self, iterator: typing.Iterable) -> None:
        self.source = iterator
        self._iterator = iter(iterator)
        self._changed = threading.Condition()
        self._buffers: typing.Deque[buffer_pb2.Buffer] = deque()
        self._size = 0
        self._running = False   # a thread uses the iterator
        self.parsing = True     # the parser still wants the buffers
        self._watching = False  # only the skip requests are of interest
        self._ended = False
        self._error: typing.Optional[BaseException] = None

    # The thread that reads the stream.

    def start(self) -> bool:
        """True if the caller must start a thread: there is none and the stream goes on."""
        with self._changed:
            if self._running or self._ended:
                return False
            self._running = True
            return True

    def wait_for_room(self) -> bool:
        """Wait until the next buffer is wanted. False if the thread must stop."""
        with self._changed:
            while self.parsing and self._size >= READ_AHEAD_BYTES:
                self._changed.wait()
            self._running = self.parsing or self._watching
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

    def put(self, buffer: buffer_pb2.Buffer) -> None:
        with self._changed:
            if self.parsing:
                self._buffers.append(buffer)
                self._size += len(buffer.chunk) + _BUFFER_COST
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
        """All the buffers that wait, at least one, or None at the end of the stream.

        All in one turn: with one lock for each buffer, a stream of small blocks is slower.
        """
        with self._changed:
            while self.parsing and not self._buffers and not self._ended:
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
        self._lock = threading.Lock()
        self._skip: typing.Set[str] = set()          # hashes the PEER asked us to skip
        self._asked: typing.Set[str] = set()         # hashes WE have already asked for
        # What the sender knows of the peer: when each start marker went out, the longest
        # time from one to its skip request, and whether to wait for the next request.
        self._skip_arrived = threading.Condition(self._lock)
        self._marker_sent: typing.Dict[str, float] = {}
        self._answer_time: float = 0.0
        self._expects_skip: bool = False
        self._outbound: typing.Deque[buffer_pb2.Buffer] = deque()
        self._outbound_ready = threading.Event()
        self._sending_done = threading.Event()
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
        self._outbound_ready.set()

    # ------------------------------------------------------------------ #
    # Sender side                                                        #
    # ------------------------------------------------------------------ #

    def should_skip(self, block_id: typing.Optional[str]) -> bool:
        if not self.enabled or not block_id:
            return False
        with self._lock:
            return block_id in self._skip

    def marker_sent(self, block_id: str) -> None:
        """The start marker of a block goes out now."""
        with self._lock:
            self._marker_sent[block_id] = time.monotonic()

    def await_skip(self, open_blocks: typing.Sequence[str]) -> None:
        """Give the peer the time to ask for the skip of the last of `open_blocks`, before
        the body of it goes out. A request for one of the others ends the wait too.

        The peer learns of the block from the start marker, and the sender can send
        megabytes before the answer comes back. This waits until the request arrives, or
        until twice the longest time that the peer needed for an answer in this call.

        A peer that sent no request in this call is not waited for. After a wait that
        brought no request, the next wait comes only after the peer sends one more. Thus
        the calls that skip nothing do not become slower, and there is at most one wait in
        vain for each block that was skipped.
        """
        waited = False
        with self._skip_arrived:
            while self._expects_skip and self._skip.isdisjoint(open_blocks):
                left = (self._marker_sent[open_blocks[-1]] + min(2 * self._answer_time, MAX_SKIP_WAIT)
                        - time.monotonic())
                if left <= 0:
                    self._expects_skip = not waited
                    return
                waited = True
                self._skip_arrived.wait(left)

    def pending_outbound(self) -> typing.List[buffer_pb2.Buffer]:
        """Everything queued right now, without waiting. Called between yields."""
        if not self.enabled:
            return []
        with self._lock:
            if not self._outbound:
                return []
            out = list(self._outbound)
            self._outbound.clear()
        self._outbound_ready.clear()
        return out

    def next_outbound(self, timeout: float) -> typing.Optional[buffer_pb2.Buffer]:
        """Block up to `timeout` seconds for one queued Buffer.

        Used by a sender whose own payload is already exhausted but which must
        hold its direction of the stream open -- see `client_grpc`.
        """
        if not self.enabled:
            return None
        if self._outbound_ready.wait(timeout):
            with self._lock:
                if self._outbound:
                    buffer = self._outbound.popleft()
                    if not self._outbound:
                        self._outbound_ready.clear()
                    return buffer
            self._outbound_ready.clear()
        return None

    def finish_sending(self) -> None:
        """No more of our own output is coming; a holding generator may end."""
        self._sending_done.set()
        self._outbound_ready.set()  # wake a waiter immediately

    def sending_finished(self) -> bool:
        return self._sending_done.is_set()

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
                self._expects_skip = True
            self._skip_arrived.notify_all()
        return True

    def reader(self, iterator: typing.Iterator) -> typing.Generator[buffer_pb2.Buffer, None, None]:
        """Pass `iterator` through, picking off skip requests on the way.

        A Buffer that carries nothing but a skip request is consumed here; one
        that also carries payload (nothing produces that today, but the encoding
        allows it) is forwarded with the `skip` field cleared, so that no part of
        the parser ever has to know this field exists.

        A thread reads the stream before the parser needs it, up to
        `READ_AHEAD_BYTES`. The parser reads, checks and writes the content of each
        block, and that takes longer than the sender needs to send it. Without the
        thread, the start marker of a block that we hold waits behind that work, and
        the sender pushes the block in the meantime.
        """
        if not self.enabled:
            yield from iterator
            return
        ahead = _ReadAhead(iterator)
        self._ahead = ahead
        self._read(ahead)
        try:
            while True:
                buffers = ahead.take()
                if buffers is None:
                    return
                while buffers:
                    yield buffers.popleft()
        finally:
            ahead.stop()

    def _read(self, ahead: _ReadAhead) -> None:
        if ahead.start():
            threading.Thread(target=self._read_loop, args=(ahead,), daemon=True,
                             name='bee-rpc-stream-control').start()

    def _read_loop(self, ahead: _ReadAhead) -> None:
        open_blocks: typing.List[str] = []
        while ahead.wait_for_room():
            buffer, error = ahead.fetch()
            if buffer is None:
                ahead.end(error)
                del error  # Its traceback can refer to this frame.
                return
            if self.observe(buffer):
                if _is_inert(buffer):
                    continue
                buffer.ClearField('skip')
            if ahead.parsing and buffer.HasField('block'):
                self._ask_early(buffer.block, open_blocks)
            ahead.put(buffer)
            del buffer

    def _ask_early(self, block: buffer_pb2.Buffer.Block, open_blocks: typing.List[str]) -> None:
        """Ask for the skip of a block that we hold as soon as its start marker arrives.

        The parser asks too, when it gets to the marker: a block can arrive earlier in
        the same stream and be stored in the meantime.
        """
        block_id = _block_id(block)
        if block_id is None:
            return
        if open_blocks and open_blocks[-1] == block_id:
            open_blocks.pop()
            return
        open_blocks.append(block_id)
        try:
            held = block_exists(block_id)
        except Exception:
            return  # The parser makes the same check and reports the error.
        if held:
            self.request_skip(block_id)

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
            self._read(self._ahead)

    def release(self) -> None:
        """Forget the peer's stream. The call is over, and it must not stay in memory."""
        self._ahead = None
