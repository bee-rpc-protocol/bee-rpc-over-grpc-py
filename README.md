# Bee-RPC: Enhancing Large Message Handling in gRPC

## Abstract

Bee-RPC is an extension of the gRPC protocol that allows efficient transfer of messages of any size while minimizing the impact on performance. This paper describes the structure of messages in Bee-RPC and how they are managed to optimize the transmission of large data.

## Introduction

The gRPC protocol is used for communication between distributed applications. However, its ability to efficiently transmit large messages can be limited. Bee-RPC addresses this limitation by enabling the transfer of large messages while maintaining optimal performance.

## Messages in Bee-RPC

A message in Bee-RPC is defined using a protobuf message, which includes several key attributes for efficient data transmission:

```protobuf
syntax = "proto3";

package buffer;

message Empty {}

message Buffer  {
    message Head {
        message Partition {
            map<int32, Partition> index = 1;
        }
        int32 index = 1;
        repeated Partition partitions = 2;
    }
    message Block {
        message Hash {
            bytes type = 1;
            bytes value = 2;
        }
        repeated Hash hashes = 1;
        repeated uint64 previous_lengths_position = 2;
    }
    optional bytes chunk = 1;
    optional bool separator = 2;
    optional bool signal = 3;
    optional Head head = 4;
    optional Block block = 5;
    optional Block skip = 6;
}

```

### Structure of a Buffer Message

- **chunk**: A message is divided into one or more fragments, each represented by a `chunk` attribute. Receivers must accumulate these fragments until they encounter a message with the `separator` attribute activated, indicating the end of the current message.
- **signal**: This attribute allows the receiver to inform the sender that it can temporarily stop sending Buffers. This prevents the receiver from storing the buffer in memory if it does not need it at that moment. When the sender receives a Buffer with the `signal` active, it can resume sending.
- **head**: The `head` attribute is used to specify the message's index and define the message's partition. The message index allows the same gRPC method to receive different objects identified by indices in its input and output. This facilitates interoperability between different objects within a single gRPC method.
- **block**: A block is a subset of the buffer associated with a hash identifier. It allows the receiver to request that the sender skip the transmission of certain parts of the buffer if it already has that data.
- **skip**: The request itself, travelling in the opposite direction to `block`: "I already hold this block, stop sending it". It is a separate field from `block` because on an inbound stream `block` already means a block boundary, and a receiver that read a skip request as one would splice the named block's content into whatever it was reconstructing.

### Block Skipping

Block skipping is opt-in per call, and both ends must opt in for it to save anything:

- A **receiver** passes a `StreamControl` to `parse_from_buffer`; it queues a skip request whenever a block that exists locally begins to arrive.
  The parser reads each block that it holds from its own disk. While it reads a large one, a thread reads the stream, so the request for the next block does not wait for the parser.
- A **sender** passes the same object to `serialize_to_buffer`; it drops the body of any block the peer has asked it to skip, and emits the block's end marker immediately.
- Over gRPC, a client opts in with `client_grpc(..., block_skip=True)`; a server handler calls `control.watch()` once it has finished parsing its request, so that requests arriving during the response are still seen.

A peer that does not honour skip requests parses them as an unknown field and ignores them, and the transfer completes exactly as it did before.

## Using Blocks (Buffer Containers)

Blocks are a fundamental feature of Bee-RPC for efficient management of large messages:

1. When the receiver receives a Buffer with the `block` attribute, a list of block identifiers and a list of indices of the Protobuf lengths affected by the block are defined.
2. The receiver checks if it already has the buffer on disk. If so, it can skip the transfer of that data.
3. The receiver returns a Buffer to the sender naming that block in the `skip` attribute.
4. The sender receives the request and stops sending the block's content, emitting the block's end marker immediately so that subsequent Buffers are no longer part of the block.
5. The receiver waits to receive that block's end marker to continue accumulating data and paying attention to the content of the following Buffers.

Steps 3 and 4 are best-effort: a sender that ignores the request transmits the block in full, and the receiver drains and discards it as it always has. Because the request cannot be sent before the block's start marker has arrived, some of the block is normally in flight already; the sender stops at the first chunk after the request lands.

### Nested Blocks

A block can contain blocks. A block of this type is stored as a multiblock directory: `_.json`, the parts, and `wbp.bin` (the object with block pointers).

- `block_depth` (in `modify_env`) sets how many levels of blocks a sender frames. With `1`, the sender sends the content of each block flat. With more, it also sends the start and end markers of the blocks inside. The `previous_lengths_position` of a marker is always relative to the block that contains it.
- A block with no `previous_lengths_position` holds the last fields of the object. Only empty parts can come after it: a receive to a directory rejects other content there. No pointer can replace that block, so `wbp.bin` has its content.
- A receiver reads any depth up to `client.MAX_BLOCK_NESTING`, independently of its own `block_depth`. It stores each block in the form that it gets: a directory if the stream frames blocks inside it, a single file if not. Thus, upgrade the receivers before you increase `block_depth` on the senders. An older receiver cannot read a nested stream.
- The receiver calculates the hash of the expansion of each block and compares it with the block id. If the two are different, it does not store the block and the parse fails. If the receiver already has a nested block, it uses its own copy of that block to calculate the hash of the block that contains it.

### Failed receives

A receive to a directory that fails removes its directory from the cache. The blocks that it stored stay in the block folder. Each one is complete and has the content that its id names. The library does not remove them, because a different process or call that uses the same `block_dir` can need them.

### Memory limits

`parse_from_buffer` holds a message in memory only when the caller asks for a parsed message. That content, with the content of the blocks that the receiver already has, cannot be more than `max_inline_size` (default: `MAX_INLINE_SIZE`, 256 MiB). A larger message raises `MessageTooLarge`. Set the limit with `modify_env(max_inline_size=...)`, or for one call with the `max_inline_size` argument of `parse_from_buffer` and `client_grpc`. The limit counts the bytes of the content, not the memory of the parsed message. A message of large fields uses approximately two times its content at the peak. A message of many small fields uses much more: 16 MiB of empty sub-messages can use more than 1 GiB. Receive a larger message as a directory (`partitions_message_mode=False`).

### Disk limits

A receive to a directory has no limit by default. To set one, use `modify_env(max_dir_size=...)`, or for one call the `max_dir_size` argument of `parse_from_buffer` and `client_grpc`. To remove the limit of `modify_env`, set `Enviroment.max_dir_size = None`.

- The limit counts the bytes that the receive writes for one message: the parts, the blocks that it stores, `wbp.bin` and `_.json`. Each message of a stream has its own limit.
- A block that the receiver already has is not written and does not count.
- `wbp.bin` is a second copy of the parts. It also has the content of a block with no `previous_lengths_position`, also of one that the receiver already has. Thus, a multiblock message can need a limit of approximately two times its size.
- A message that passes the limit raises `MessageTooLarge`. The receive removes its files from the cache. The blocks that it stored stay in the block folder (see "Failed receives"), and they are not more than the limit.

`read_bee_file` does not read a frame of more than `MAX_FRAME_SIZE` (4 MiB). The traces of `debug` give the type and the size of a message, not its content.

### Blocks in the files of the application

By default, the library finds a block only as the file `block_dir + block_id`. An application can already hold the bytes of a block in a file of its own, for example after a header. `resolve_block` (in `modify_env`) tells the library where they are, so a second copy is not necessary:

```python
from bee_rpc.utils import BlockLocation, modify_env

index = {block_id: BlockLocation(path='/data/document', offset=128, length=4096)}
modify_env(resolve_block=index.get)
```

The function gets the block id in hexadecimal. It returns a `BlockLocation`, or `None` if it does not know the block.

- The block directory is first. If the block is there, the library does not call the function.
- A located block is always a single block, never a multiblock directory.
- The library only reads the file. It does not write, move or delete it. Do not put the file in `block_dir` or `cache_dir`.
- The library compares the range with the block id each time that it reads the block. If they are different, the read fails and gives no byte of the range. If the file changes during the read, the read stops before the first piece that is different.
- The library calls the function from many threads and for each block marker. Make it fast and safe for threads. Return a location only if the file still has the bytes: the receiver tells the sender to skip each block that the function locates.
- `block_splitter.split_block` does not split a located block. It returns `False`.
- A later call of `modify_env` without `resolve_block` keeps the function. To remove it, set `Enviroment.resolve_block = None`.

### Blocks with too much direct content

The direct content of a block is the data that is not in one of its sub-blocks. A protobuf message cannot be larger than 2 GiB. If a sender sends a block flat, the receiver can get a block that it cannot parse. `block_splitter.split_block` corrects this. It reads the expansion of the block as a stream and walks it with the descriptor of the message type. It moves the fields that the caller selects into blocks of their own. The expansion does not change, so the block id does not change.

## Conclusion

Bee-RPC is an extension of the gRPC protocol that enables efficient transfer of messages of any size while maintaining optimal performance. By dividing messages into fragments, using signals, and allowing block management, this extension becomes a valuable tool for applications that require efficient transfer of large data. Its ability to adapt to different indices facilitates interoperability between objects within a single gRPC method, making it a versatile solution for distributed applications.

## References

- [gRPC Website](https://grpc.io/)
- [Protocol Buffers Documentation](https://developers.google.com/protocol-buffers)
- [Protocol Buffers Encoding Specification](https://developers.google.com/protocol-buffers/docs/encoding#simple)
- [Protocol Buffers Encoded Proto Size Limitations](https://protobuf.dev/programming-guides/encoding/#size-limit)
