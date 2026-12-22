#!/usr/bin/env python3
"""A text field must count as its UTF-8 bytes, not as its characters.

`search_on_message` and `search_on_message_real` calculate the position of each field.
They used `len(value)` for a string field, which is the number of characters. A text
that is not ASCII moved the position of each block after it. Then `build_multiblock`
raised an exception, or wrote an object that protobuf cannot parse.

Run:  python -m unittest tests.test_non_ascii_text_length
"""
import hashlib
import json
import os
import shutil
import tempfile
import unittest

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from bee_rpc import block_builder
from bee_rpc.reader import read_multiblock_directory
from bee_rpc.utils import METADATA_FILE_NAME, modify_env

TEXTS = {
    "2 bytes": "h\u00e9llo \u00f1",
    "3 bytes": "\u65e5\u672c \u20ac",
    "4 bytes": "\U0001f41d bee",
    # 100 characters use a varint of one byte, but 200 bytes use a varint of two.
    "crosses 127 in bytes only": "\u00f1" * 100,
}

# The results of v0.0.6 for `_ascii_message`.
ASCII_ID = "722d430c5a10bcbdf681a93e88d74a85dd7771b28c5e062a761b4e41471a48d4"
ASCII_POSITIONS = [[235, 241], [9249]]


def _node_class():
    """The class of a message that has each kind of text field before a block.

    message Node {
        string text = 1;
        repeated string texts = 2;
        map<string, string> labels = 3;
        oneof choice { string note = 4; bytes raw = 5; }
        Node child = 6;
        repeated Node children = 7;
        bytes data = 8;
    }
    """
    field = descriptor_pb2.FieldDescriptorProto
    file = descriptor_pb2.FileDescriptorProto(
        name="non_ascii_text_length.proto", package="non_ascii_text_length", syntax="proto3")
    node = file.message_type.add(name="Node")
    node.oneof_decl.add(name="choice")
    entry = node.nested_type.add(name="LabelsEntry")
    entry.options.map_entry = True
    for number, name in enumerate(("key", "value"), start=1):
        entry.field.add(name=name, number=number, type=field.TYPE_STRING,
                        label=field.LABEL_OPTIONAL)

    def add(name, number, _type, repeated=False, **kwargs):
        node.field.add(name=name, number=number, type=_type, **kwargs,
                       label=field.LABEL_REPEATED if repeated else field.LABEL_OPTIONAL)

    self_name = ".non_ascii_text_length.Node"
    add("text", 1, field.TYPE_STRING)
    add("texts", 2, field.TYPE_STRING, repeated=True)
    add("labels", 3, field.TYPE_MESSAGE, repeated=True, type_name=self_name + ".LabelsEntry")
    add("note", 4, field.TYPE_STRING, oneof_index=0)
    add("raw", 5, field.TYPE_BYTES, oneof_index=0)
    add("child", 6, field.TYPE_MESSAGE, type_name=self_name)
    add("children", 7, field.TYPE_MESSAGE, repeated=True, type_name=self_name)
    add("data", 8, field.TYPE_BYTES)

    pool = descriptor_pool.DescriptorPool()
    pool.Add(file)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName(self_name[1:]))


Node = _node_class()


class NonAsciiTextLength(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="non-ascii-")
        self.addCleanup(shutil.rmtree, self.root, True)
        blocks = os.path.join(self.root, "blocks")
        os.makedirs(blocks)
        modify_env(cache_dir=self.root + os.sep, block_dir=blocks + os.sep)
        self.contents = {}  # pointer -> the content of its block
        self.hashes = []

    def _block(self, content: bytes) -> bytes:
        path = os.path.join(self.root, "content.bin")
        with open(path, "wb") as f:
            f.write(content)
        block_hash, block = block_builder.create_block(file_path=path, copy=True)
        pointer = block.SerializeToString()
        self.contents[pointer] = content
        self.hashes.append(block_hash)
        return pointer

    def _expand(self, message):
        """The same message, with the content of each block in the place of its pointer."""
        expanded = type(message)()
        expanded.CopyFrom(message)

        def replace(node):
            node.data = self.contents.get(node.data, node.data)
            if node.HasField("child"):
                replace(node.child)
            for child in node.children:
                replace(child)

        replace(expanded)
        return expanded

    def _assert_builds_the_expansion(self, message):
        object_id, directory = block_builder.build_multiblock(message, self.hashes)
        expected = self._expand(message).SerializeToString()

        written = b"".join(read_multiblock_directory(directory=directory, ignore_blocks=True))
        self.assertEqual(written, expected)
        self.assertEqual(object_id, hashlib.sha3_256(expected).digest())

        # The last position of each entry is the length of the block in the expansion.
        with open(os.path.join(directory, METADATA_FILE_NAME)) as f:
            entries = [entry for entry in json.load(f) if isinstance(entry, list)]
        self.assertEqual(len(entries), len(self.hashes))
        for block_id, positions in entries:
            content = next(c for c in self.contents.values()
                           if hashlib.sha3_256(c).hexdigest() == block_id)
            for position in positions:
                self.assertLess(position, len(expected))
            length = block_builder.get_position_length(positions[-1], expected)
            self.assertEqual(length, len(content))
            start = positions[-1] + len(block_builder.encode_bytes(length))
            self.assertEqual(expected[start:start + length], content)
            # Each other position is the length of a message that contains the block.
            for position in positions[:-1]:
                size = block_builder.get_position_length(position, expected)
                first = position + len(block_builder.encode_bytes(size))
                self.assertLessEqual(first, positions[-1])
                self.assertGreaterEqual(first + size, start + length)
                Node.FromString(expected[first:first + size])
        return object_id, entries

    def _for_each_text(self, make):
        for name, text in TEXTS.items():
            with self.subTest(text=name):
                self.contents, self.hashes = {}, []
                self._assert_builds_the_expansion(make(text))

    def test_text_in_the_message_of_the_block(self):
        self._for_each_text(lambda text: Node(text=text, data=self._block(b"\xff" * 9000)))

    def test_text_in_a_repeated_string_field(self):
        self._for_each_text(lambda text: Node(
            texts=[text, "ascii", text], data=self._block(b"\xff" * 9000)))

    def test_text_in_a_map(self):
        self._for_each_text(lambda text: Node(
            labels={text: text}, data=self._block(b"\xff" * 9000)))

    def test_text_in_a_oneof(self):
        self._for_each_text(lambda text: Node(note=text, data=self._block(b"\xff" * 9000)))

    def test_text_and_block_in_a_nested_message(self):
        self._for_each_text(lambda text: Node(
            text=text, child=Node(text=text, data=self._block(b"\xff" * 9000))))

    def test_text_in_a_nested_message_before_the_block(self):
        self._for_each_text(lambda text: Node(
            child=Node(text=text), data=self._block(b"\xff" * 9000)))

    def test_text_in_repeated_messages_with_several_blocks(self):
        self._for_each_text(lambda text: Node(
            text=text,
            children=[
                Node(text=text, data=self._block(b"\xff" * 9000)),
                Node(text=text),
                Node(note=text, child=Node(text=text, data=self._block(b"\xfe" * 100))),
            ],
            data=self._block(b"\xfd" * 5000)))

    def _ascii_message(self):
        return Node(
            text="hello", texts=["one", "two"], labels={"key": "value"}, note="n" * 200,
            children=[Node(text="a", data=self._block(b"\xff" * 9000)), Node(text="b")],
            data=self._block(b"\xfd" * 5000))

    def test_ascii_text_gives_the_result_of_v0_0_6(self):
        object_id, entries = self._assert_builds_the_expansion(self._ascii_message())
        self.assertEqual(object_id.hex(), ASCII_ID)
        self.assertEqual([positions for _, positions in entries], ASCII_POSITIONS)


if __name__ == "__main__":
    unittest.main()
