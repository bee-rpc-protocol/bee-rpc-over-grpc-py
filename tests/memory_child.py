"""One receive, in a process of its own, to measure its peak of memory.

Used by test_bounded_memory.py:  python memory_child.py <case> <size in MiB> <directory>
It prints one JSON line: `growth` is how much the peak of resident memory passed the memory
in use before the receive, in bytes.
"""
import json
import os
import sys

from bee_rpc import block_builder, buffer_pb2
from bee_rpc.client import parse_from_buffer
from bee_rpc.utils import MessageTooLarge, WITHOUT_BLOCK_POINTERS_FILE_NAME, block_pointer, \
    encode_bytes, modify_env

MIB = 1024 * 1024
LIMIT = 16 * MIB


def status(field: str) -> int:
    with open('/proc/self/status') as f:
        for line in f:
            if line.startswith(field + ':'):
                return int(line.split()[1]) * 1024
    raise RuntimeError(field)


def stream(size: int):
    """One message of `size` MiB, in chunks of 1 MiB. Each chunk is new memory."""
    yield buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1))
    for i in range(size):
        yield buffer_pb2.Buffer(chunk=b'x' * MIB)
    yield buffer_pb2.Buffer(separator=True)


def over_the_limit(size: int, root: str) -> dict:
    modify_env(max_inline_size=LIMIT)
    try:
        next(parse_from_buffer(stream(size), indices={1: bytes}, partitions_message_mode=True))
    except MessageTooLarge:
        return {'rejected': True}
    return {'rejected': False}


def under_the_limit(size: int, root: str) -> dict:
    """A protobuf message of `size` MiB that is parsed in memory."""
    def buffers():
        # The field 1 (`chunk`) of a Buffer, with `size` MiB.
        length, varint = size * MIB, b''
        while length > 0x7F:
            varint += bytes([length & 0x7F | 0x80])
            length >>= 7
        yield buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1),
                                chunk=b'\x0a' + varint + bytes([length]))
        for i in range(size):
            yield buffer_pb2.Buffer(chunk=b'x' * MIB)
        yield buffer_pb2.Buffer(separator=True)

    message = next(parse_from_buffer(buffers(), indices={1: buffer_pb2.Buffer},
                                     partitions_message_mode=True))
    # HasField, not the field or ByteSize: those make copies.
    return {'read': message.HasField('chunk')}


def to_a_directory(size: int, root: str) -> dict:
    """A part of `size` MiB, then a block, saved to a directory with its `wbp.bin`."""
    path = os.path.join(root, 'content')
    with open(path, 'wb') as f:
        f.write(b'z' * 4096)
    block_hash, _ = block_builder.create_block(file_path=path, copy=True)
    block_id = block_hash.hex()

    def buffers():
        # A Buffer whose field 1 (`chunk`) is the block, and then `size` MiB in the field 7,
        # which the class does not know.
        content = 4096
        marker = buffer_pb2.Buffer.Block(hashes=block_pointer(block_id).hashes,
                                         previous_lengths_position=[1])
        yield buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1),
                                chunk=b'\x0a' + encode_bytes(content))
        yield buffer_pb2.Buffer(block=marker)
        yield buffer_pb2.Buffer(block=marker)
        yield buffer_pb2.Buffer(chunk=b'\x3a' + encode_bytes(size * MIB))
        for i in range(size):
            yield buffer_pb2.Buffer(chunk=b'x' * MIB)
        yield buffer_pb2.Buffer(separator=True)

    result = next(parse_from_buffer(buffers(), indices={1: buffer_pb2.Buffer},
                                    partitions_message_mode=False))
    return {'wbp': os.path.getsize(os.path.join(result.dir, WITHOUT_BLOCK_POINTERS_FILE_NAME))}


def last_block_to_a_directory(size: int, root: str) -> dict:
    """A block of `size` MiB with no positions, which goes into `wbp.bin`."""
    path = os.path.join(root, 'content')
    with open(path, 'wb') as f:
        f.write(b'\x3a' + encode_bytes(size * MIB))
        for i in range(size):
            f.write(b'x' * MIB)
    block_hash, _ = block_builder.create_block(file_path=path, copy=True)
    marker = buffer_pb2.Buffer(block=block_pointer(block_hash.hex()))
    buffers = [buffer_pb2.Buffer(head=buffer_pb2.Buffer.Head(index=1), chunk=b''),
               marker, marker, buffer_pb2.Buffer(separator=True)]

    result = next(parse_from_buffer(iter(buffers), indices={1: buffer_pb2.Buffer},
                                    partitions_message_mode=False))
    return {'wbp': os.path.getsize(os.path.join(result.dir, WITHOUT_BLOCK_POINTERS_FILE_NAME))}


if __name__ == '__main__':
    case, size, root = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    blocks = os.path.join(root, 'blocks') + os.sep
    os.makedirs(blocks, exist_ok=True)
    modify_env(cache_dir=root + os.sep, block_dir=blocks)
    os.makedirs(root + os.sep + 'grpcbigbuffer', exist_ok=True)
    before = status('VmRSS')
    result = globals()[case](size, root)
    result['growth'] = status('VmHWM') - before
    print(json.dumps(result))
