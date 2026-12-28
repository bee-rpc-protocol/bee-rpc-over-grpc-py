import json
import os.path
from typing import BinaryIO, Callable, Optional, Sequence, Union, List, Tuple, Dict

from bee_rpc.reader import read_block
from bee_rpc.validate_lengths_tree import validate_lengths_tree
from bee_rpc.utils import METADATA_FILE_NAME, WITHOUT_BLOCK_POINTERS_FILE_NAME, Enviroment, \
    create_lengths_tree, encode_bytes, get_varint_at_position, get_pruned_block_length, \
    block_pointer, block_pointer_length, expanded_index, expanded_starts, \
    BlockLocation, DiskLimit, locate_block, CHUNK_SIZE


def compute_wbp_lengths(
        tree: Dict[int, Union[Dict, str]],
        file_list: List[Union[str, BlockLocation]],
        pointer_lengths: Dict[int, int],
        starts: Optional[Sequence[int]] = None,
) -> Dict[int, int]:
    """The length each varint must state once blocks are replaced by their pointers.

    `pointer_lengths` says how long the pointer written at each position will be --
    the very lengths of the pointers that `generate_wbp_file` then writes, so the two cannot
    disagree.
    They used to be a constant here and a separately built message there, and drifted
    into two different encodings of the same object.

    `starts` is `expanded_starts(file_list)`, if the caller already has it.
    """
    if starts is None:
        starts = expanded_starts(file_list)

    def __rec_compute_wbp_lengths(_tree: Dict[int, Union[Dict, str]], _file_list: List[Union[str, BlockLocation]]) \
            -> Dict[int, Tuple[int, int]]:  # Tuple is wbp length and augmented pruned length.
        lengths: Dict[int, Tuple[int, int]] = {}
        for key, value in _tree.items():
            position_length: int = get_varint_at_position(key, _file_list, starts=starts)
            if isinstance(value, Dict):
                pruned_length: int = 0
                for k, v in __rec_compute_wbp_lengths(
                        _tree=value,
                        _file_list=_file_list
                ).items():
                    pruned_length += v[1]
                    lengths[k] = (v[0], 0)

            else:
                pruned_length: int = get_pruned_block_length(value, pointer_lengths[key])

            if pruned_length > position_length:
                raise Exception("gRPCbb on block_driver compute_wbp_lengths method, "
                                "the pruned_length can't be greater than the real length.")
            lengths[key] = (
                position_length - pruned_length,
                pruned_length + len(encode_bytes(position_length)) - len(encode_bytes(position_length - pruned_length))
            )
        return lengths

    return {k: v[0] for k, v in __rec_compute_wbp_lengths(_tree=tree, _file_list=file_list).items()}


def _copy(source: BinaryIO, target: BinaryIO, length: int):
    """Copy `length` bytes, at most CHUNK_SIZE in memory."""
    while length:
        piece = source.read(min(CHUNK_SIZE, length))
        if not piece:
            raise Exception('gRPCbb block driver: a part of the object is shorter than it was.')
        target.write(piece)
        length -= len(piece)


def _write_part(path: str, edits: List[Tuple[int, int]], target: BinaryIO):
    """Write the file `path` to `target`, by chunks. For each (position, value) of `edits`,
    in the order of the positions, the varint at that position is replaced by `value`."""
    with open(path, 'rb') as source:
        for position, value in edits:
            if position < source.tell():
                raise Exception('gRPCbb block driver error on set varint value')
            _copy(source, target, position - source.tell())
            while True:  # The varint that `value` replaces.
                byte = source.read(1)
                if not byte:
                    raise Exception('gRPCbb block driver error on set varint value')
                if not byte[0] & 0x80:
                    break
            target.write(encode_bytes(value))
        for piece in iter(lambda: source.read(CHUNK_SIZE), b''):
            target.write(piece)


def generate_wbp_file(
        dirname: str,
        inherited: Optional[Sequence[bytes]] = None,
        debug: Callable[[str], None] = lambda s: None,
        limit: Optional[DiskLimit] = None,
):
    """Write the object with block pointers for an already-stored directory.

    `inherited` is the hash-type context this directory sits in. None -- the default
    -- means it is the top of a stored tree: its pointers spell out their own hash
    types, because there is nothing above them to ask. Pass the enclosing pointer's
    resolved types for a nested one, and its pointers are written in the compressed
    form that inherits them.

    A block with no positions in `_.json` is not the content of one field: its bytes are the
    last fields of the object (a sender can put the last fields of a message in a block).
    Only empty parts can come after it. No pointer can replace it, so the file with block
    pointers has its content, and thus parses as the expansion does.

    The parts and that block are copied by chunks: the memory that this uses does not grow
    with their size.

    `limit`, when given, counts the bytes of that file. A receive uses it.
    """
    with open(dirname + '/' + METADATA_FILE_NAME, 'r') as f:
        _json: List[Union[
            int,
            List[str, List[int]]
        ]] = json.load(f)
           
    wbp_length = sum(os.path.getsize(os.path.join(dirname, str(e))) for e in _json if isinstance(e, int))     
    debug(f"Generate wbp file with length {(wbp_length / (1024 * 1024)):.2f} MB")
    
    omit_types: bool = inherited is not None
    blocks: Dict[str, List[List[int]]] = {}
    pointer_lengths: Dict[int, int] = {}
    # What the output has for each entry of `file_list`: the path of a part, or the bytes
    # that replace a block.
    output: List[Union[str, bytes]] = []
    file_list: List[Union[str, BlockLocation]] = []
    last_block: Optional[str] = None  # A block with no positions.
    for i, e in enumerate(_json):
        if type(e) == int:
            file_list.append(dirname + '/' + str(e))
            output.append(dirname + '/' + str(e))
        else:
            # This one-liner checks that the block 'e' meets the required structure:
            # 1. isinstance(e, list): 'e' must be a list.
            # 2. len(e) == 2: 'e' must have exactly two elements.
            # 3. isinstance(e[0], str): The first element must be a string.
            # 4. isinstance(e[1], list): The second element must be a list.
            # 5. all(isinstance(x, int) for x in e[1]): Every item in the inner list must be an integer.
            # 6. all(e[1][i] <= e[1][i+1] for i in range(len(e[1]) - 1)): The numbers in the inner list must be sorted in ascending order.
            #
            # The entire condition is wrapped in a 'not' so that if any of these requirements are not met,
            # the condition becomes True and a Exception is raised.
            if not (
                isinstance(e, list) and
                len(e) == 2 and
                isinstance(e[0], str) and
                isinstance(e[1], list) and
                all(isinstance(x, int) for x in e[1]) and
                all(e[1][i] <= e[1][i+1] for i in range(len(e[1]) - 1))
            ):
                raise Exception('bee-rpc: Invalid block on _.json file.')
            
            block_name = e[0]
            block_lengths = e[1]
            # `file_list` says where the bytes are. `output` has the pointer.
            file_list.append(locate_block(block_name) or Enviroment.block_dir + block_name)
            if not block_lengths:
                # Content after it would be outside the lengths of the parts before it.
                if not all(type(x) is int and not os.path.getsize(os.path.join(dirname, str(x)))
                           for x in _json[i + 1:]):
                    raise Exception('bee-rpc: Invalid block on _.json file.')
                last_block = block_name
                output.append(b'')
                continue
            output.append(block_pointer(block_id=block_name, omit_types=omit_types).SerializeToString())

            if block_name not in blocks: blocks[block_name] = [block_lengths]
            else:                        blocks[block_name].append(block_lengths)

            # Measured once, here, and used by both the arithmetic below and the
            # bytes emitted at the end -- the same pointer, so they cannot diverge.
            pointer_lengths[block_lengths[-1]] = block_pointer_length(
                block_id=block_name, omit_types=omit_types)

    debug("Validate lenghts tree")

    # Where each part and block starts in the expansion, measured once for every
    # lookup below. Each lookup used to measure all the entries before its position,
    # with a stat() -- and for a multiblock directory, a walk of its metadata -- per
    # entry: quadratic in the number of entries.
    starts: List[int] = expanded_starts(file_list)

    # Raises rather than returning: a caller that cannot be told its object is
    # unusable has no way to stop, retry or report, and the failure surfaces
    # somewhere else entirely.
    validate_lengths_tree(blocks=blocks, file_list=file_list,
                          pointer_lengths=pointer_lengths, debug=debug, starts=starts)

    debug("Create lengths tree")
    tree: Dict[int, Union[Dict, str]] = create_lengths_tree(blocks)

    debug("Compute lengths tree")
    recalculated_lengths: Dict[int, int] = compute_wbp_lengths(
        tree=tree, file_list=file_list, pointer_lengths=pointer_lengths, starts=starts)

    edits: Dict[int, List[Tuple[int, int]]] = {}  # For each entry, (position in it, value).
    for position, value in sorted(recalculated_lengths.items()):
        index: int = expanded_index(position, starts)
        if type(output[index]) is not str:
            raise Exception('gRPCbb block driver error on set varint value')
        edits.setdefault(index, []).append((position - starts[index], value))

    debug("Write wbp file")
    with open(dirname + '/' + WITHOUT_BLOCK_POINTERS_FILE_NAME, 'wb') as file:
        f = limit.writer(file) if limit else file
        for index, entry in enumerate(output):
            if type(entry) is bytes:
                f.write(entry)
            else:
                _write_part(path=entry, edits=edits.get(index, []), target=f)
        if last_block is not None:  # All that comes after it is empty.
            for piece in read_block(block_id=last_block, ignore_blocks=True):
                f.write(piece)
