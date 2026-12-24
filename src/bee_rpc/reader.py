import json
import os
import shutil
from io import BufferedReader
from itertools import zip_longest
from typing import Callable, Generator, List, Optional, Union, Tuple

from google.protobuf.message import DecodeError
from bee_rpc import buffer_pb2
from bee_rpc.utils import Signal, CHUNK_SIZE, METADATA_FILE_NAME, Enviroment, block_pointer, \
    BlockLocation, locate_block, MAX_FRAME_SIZE


def block_exists(block_id: str, is_dir: bool = False, debug: Callable[[str], None] = lambda s: None) -> bool|Tuple[bool, bool]:
    """
    This is a very bad pattern.    
    If is_dir is False, returns if if the file or directory block_id exists. 
    If is_dir is True, return if exists and if is a directory or not.
    A block that only `Enviroment.resolve_block` finds exists, and is not a directory.
    
    TODO Should be two separate functions.
    """
    debug(f"Check if block exists {Enviroment.block_dir + block_id}")
    try:
        f: bool = os.path.isfile(Enviroment.block_dir + block_id)
        d: bool = os.path.isdir(Enviroment.block_dir + block_id)
        if not f and not d:
            f = locate_block(block_id) is not None
    except Exception as e:
        raise Exception(
            'gRPCbb error checking block: ' + str(e) + " " + str(Enviroment.block_dir) + " " + str(
                block_id) + " " + str(is_dir)
        )
    return f or d if not is_dir else (f or d, d)


def read_file_by_chunks(filename: str, signal: Signal = None, debug: Callable[[str], None] = lambda s: None,
                        offset: int = 0, length: Optional[int] = None) -> Generator[bytes, None, None]:
    """Stream `length` bytes of a file from `offset`, or all the bytes from there if None."""
    debug(f"Read file by chunks {filename}")
    if not signal: signal = Signal(exist=False)
    signal.wait()
    try:
        with BufferedReader(open(filename, 'rb')) as f:
            if offset: f.seek(offset)
            while True:
                f.flush()
                signal.wait()
                piece: bytes = f.read(CHUNK_SIZE if length is None else min(CHUNK_SIZE, length))
                if len(piece) == 0: return
                if length is not None: length -= len(piece)
                yield piece
    except Exception as e:
        # Not hidden: the reader would take the content that is absent for an empty file.
        debug(f"Exception on read file by chunks: {e}")
        raise
    finally:
        debug(f"Finalized read file by chunks {filename}")

# TODO should be re-implemented like utils.getsize
def read_multiblock_directory(directory: str, delete_directory: bool = False, ignore_blocks: bool = True, debug: Callable[[str], None] = lambda s: None, _depth: int = 1) \
        -> Generator[Union[bytes, buffer_pb2.Buffer.Block], None, None]:
    debug(f"Read multiblock directory {directory}. Delete dir: {delete_directory}.  Ignore blocks: {ignore_blocks}")
    if directory[-1] != '/':
        directory = directory + '/'
    for e in json.load(open(
            directory + METADATA_FILE_NAME,
    )):
        if type(e) == int:
            yield from read_file_by_chunks(filename=directory + str(e))
        else:
            block_id: str = e[0]
            if type(block_id) != str:
                debug(f"'gRPCbb error on block metadata file ( _.json ).' for block {block_id} on read_multiblock_directory")
                raise Exception('gRPCbb error on block metadata file ( _.json ).')
            if not ignore_blocks:
                # Fully typed, always: a stream has no surrounding structure a
                # reader could consult, so an omitted hash type on the wire is
                # simply unresolvable. Compression by inheritance is a property of
                # storage, where the containing block is there to be asked.
                block = block_pointer(block_id=block_id)
                block.previous_lengths_position.extend(e[1])
                debug("- yielding block init")
                yield block
                debug(f"yielded block init")
                # The marker already names the block; what follows it on the wire is
                # the block's *content*. Flat, by default: a block that is itself a
                # multiblock directory used to be expanded with ignore_blocks=False
                # here, which emitted its sub-blocks' markers carrying
                # `previous_lengths_position` values that are offsets into the nested
                # block's own stream, into a stream where they mean nothing. A
                # receiver that took them for its own wrote metadata in two mixed
                # coordinate systems that no length arithmetic can make sense of.
                # The bytes are the same either way, and a directory block's id is
                # the hash of exactly this expansion (block_builder.generate_id), so
                # the receiver can verify it.
                #
                # Where `Enviroment.block_depth` reaches one level further, the nested
                # level is framed too, and a receiver that reads that deep gives the
                # block its own `_.json` (client.save_block_content), so its offsets
                # stay in its own coordinates. Without it the receiver holds the
                # block as one flat file holding the whole expansion.
                nested = _depth < Enviroment.block_depth
                yield from read_block(block_id=block_id, debug=debug,
                                      ignore_blocks=not nested, _depth=_depth + 1)
                debug("- yielding block end")
                yield block
                debug(f"yielded block end")
            else:
                yield from read_block(block_id=block_id, debug=debug, ignore_blocks=ignore_blocks)

    if delete_directory:
        shutil.rmtree(directory)


def _verify_single_file_block(location: BlockLocation, block_id: str,
                              piece_digests: Optional[List[bytes]] = None) -> None:
    """Fail closed before a block's bytes enter a serialized stream.

    A single-file block is content-addressed: its id is its bytes under the algorithm
    this node addresses blocks by (see block_builder.create_block /
    utils.get_file_hash and Enviroment.hash_factory). If the block file is
    present but truncated/corrupt at rest (torn write, interrupted copy, a race with
    the documented `rm -rf __block__` cleanup), read_file_by_chunks() would stream
    the short/empty content into the buffer with NO error — producing a `.bee`/stream
    that carries the Buffer.Block marker but little or no payload ("has Block() but no
    blocks"). Verify the content hash up front and raise instead of emitting garbage.

    Only the range of `location` is read. `piece_digests`, if given, gets the hash of
    each piece of CHUNK_SIZE bytes, so that a second read can be compared with this one.
    """
    hasher = Enviroment.hash_factory()
    remaining: int = location.length
    with open(location.path, 'rb') as f:
        f.seek(location.offset)
        while remaining > 0:
            piece = f.read(min(CHUNK_SIZE, remaining))
            if not piece:
                break
            remaining -= len(piece)
            hasher.update(piece)
            if piece_digests is not None:
                piece_digests.append(_digest(piece))
    if hasher.hexdigest() != block_id:
        raise Exception(
            'gRPCbb: block content hash mismatch for ' + block_id
            + ' (got ' + hasher.hexdigest() + ', ' + str(location.length)
            + ' bytes) — refusing to serialize a corrupt/truncated block.'
        )
    if remaining:
        raise Exception(
            'gRPCbb: the location of block ' + block_id + ' states ' + str(location.length)
            + ' bytes, but its file does not hold that range.'
        )


def _digest(piece: bytes) -> bytes:
    hasher = Enviroment.hash_factory()
    hasher.update(piece)
    return hasher.digest()


def _read_resolved_block(location: BlockLocation, block_id: str) -> Generator[bytes, None, None]:
    """Stream a block from a file of the application.

    The application can replace that file after the check of the hash, and a slow
    reader makes that interval long. Thus each piece is compared with the piece that
    was checked before it goes out.
    """
    checked: List[bytes] = []
    _verify_single_file_block(location, block_id, piece_digests=checked)
    for piece, digest in zip_longest(
            read_file_by_chunks(filename=location.path, offset=location.offset, length=location.length),
            checked
    ):
        if piece is None or _digest(piece) != digest:
            raise Exception('gRPCbb: the file of block ' + block_id + ' changed during the read.')
        yield piece


def read_block(block_id: str, debug: Callable[[str], None] = lambda s: None, ignore_blocks: bool = True, _depth: int = 1) -> Generator[Union[bytes, buffer_pb2.Buffer.Block], None, None]:
    """Stream a block's content, whichever shape it is stored in.

    `ignore_blocks` carries the caller's framing choice all the way down. It used
    to stop here: a block that is itself a multiblock directory was always
    expanded with ignore_blocks=False, so a caller asking for a flat byte stream
    still got `Buffer.Block` markers back from the nested level -- objects, not
    bytes -- and had to filter them out to write or hash the result. The bytes
    were right once filtered, but no caller could take the contract at its word.
    """
    path: str = Enviroment.block_dir + block_id
    location: Optional[BlockLocation] = locate_block(block_id)
    debug(f"Reading block {block_id}. location -> {location}")
    if location is not None and location.path == path:
        # Verify integrity before yielding any bytes; a bad block must abort the
        # stream, not silently produce a payload-less Block() marker.
        _verify_single_file_block(location, block_id)
        size = 0
        for piece in read_file_by_chunks(filename=path):
            size += len(piece)
            yield piece
        if size != location.length:
            raise Exception('gRPCbb: the file of block ' + block_id + ' changed during the read.')

    elif location is not None:
        yield from _read_resolved_block(location, block_id)

    elif os.path.isdir(path):
        yield from read_multiblock_directory(
            directory=path,
            ignore_blocks=ignore_blocks,
            _depth=_depth
        )

    else:
        debug(f'gRPCbb: Error reading block {block_id}')
        raise Exception('gRPCbb: Error reading block.')


def read_from_registry(filename: str, signal: Signal = None, debug: Callable[[str], None] = lambda s: None) -> Generator[buffer_pb2.Buffer, None, None]:
    is_dir = os.path.isdir(filename)
    debug(f"Read from registry {filename}. Is dir: {is_dir}")
    for c in read_multiblock_directory(
            directory=filename,
            ignore_blocks=False,
            debug=debug
    ) if is_dir else \
            read_file_by_chunks(
                filename=filename,
                signal=signal,
                debug=debug
            ):
        yield buffer_pb2.Buffer(chunk=c) if type(c) is bytes else buffer_pb2.Buffer(block=c)


def read_bee_file(filename: str) -> Generator[buffer_pb2.Buffer, None, None]:
    """
    Reads a `.bee` file containing serialized buffer_pb2.Buffer objects with length-prefixed encoding.

    Each message is preceded by a 4-byte big-endian integer indicating its length. This function
    parses and yields each message as a buffer_pb2.Buffer object.

    Args:
        filename (str): Path to the `.bee` file.

    Yields:
        buffer_pb2.Buffer: Parsed protobuf message.

    Raises:
        ValueError: If a message cannot be fully read or deserialized, or states more than
            MAX_FRAME_SIZE bytes.
    """
    with open(filename, 'rb') as f:
        while True:
            # Read the 4-byte length prefix
            size_bytes = f.read(4)
            if not size_bytes:
                break  # End of file

            if len(size_bytes) != 4:
                raise ValueError("Invalid file format: Could not read message size.")

            # Decode the length of the message
            message_size = int.from_bytes(size_bytes, byteorder='big')

            if message_size > MAX_FRAME_SIZE:
                raise ValueError(
                    f"Invalid file format: a message of {message_size} bytes is larger than "
                    f"the limit of {MAX_FRAME_SIZE} bytes.")

            # Read the message content based on the length
            message_bytes = f.read(message_size)
            if len(message_bytes) != message_size:
                raise ValueError("Invalid file format: Incomplete message data.")

            # Parse the message
            buff = buffer_pb2.Buffer()
            try:
                buff.ParseFromString(message_bytes)
            except DecodeError as e:
                raise ValueError(f"Failed to parse message: {e}")

            yield buff
