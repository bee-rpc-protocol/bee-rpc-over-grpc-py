#!/usr/bin/env python3
"""The memory that a receive uses does not grow with the size of what it receives.

Each case runs in a process of its own (memory_child.py), which gives the growth of its
peak of resident memory. Linux only.

Run:  python -m pytest tests/test_bounded_memory.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import bee_rpc

MIB = 1024 * 1024
CHILD = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'memory_child.py')


@unittest.skipUnless(os.path.exists('/proc/self/status'), 'needs /proc')
class BoundedMemory(unittest.TestCase):
    def _run(self, case: str, size: int) -> dict:
        root = tempfile.mkdtemp(prefix='bounded-memory-')
        self.addCleanup(shutil.rmtree, root, True)
        # The child uses the same bee_rpc as this process.
        source = os.path.dirname(os.path.dirname(os.path.abspath(bee_rpc.__file__)))
        env = dict(os.environ, PYTHONPATH=source)
        out = subprocess.run([sys.executable, CHILD, case, str(size), root], env=env,
                             check=True, capture_output=True, text=True, timeout=300).stdout
        result = json.loads(out.splitlines()[-1])
        print('%s %d MiB: %.1f MiB' % (case, size, result['growth'] / MIB))
        return result

    def test_a_message_over_the_limit_is_rejected_with_a_fixed_peak(self):
        small, large = self._run('over_the_limit', 64), self._run('over_the_limit', 128)
        for result in (small, large):
            self.assertTrue(result['rejected'])
            self.assertLess(result['growth'], 48 * MIB)  # The limit is 16 MiB.
        self.assertLess(large['growth'] - small['growth'], 8 * MIB)

    def test_a_last_block_goes_into_wbp_with_a_fixed_peak(self):
        small = self._run('last_block_to_a_directory', 64)
        large = self._run('last_block_to_a_directory', 128)
        for size, result in ((64, small), (128, large)):
            self.assertGreater(result['wbp'], size * MIB)
            self.assertLess(result['growth'], 32 * MIB)
        self.assertLess(large['growth'] - small['growth'], 8 * MIB)

    def test_a_large_field_in_memory_costs_about_two_times_its_size(self):
        result = self._run('under_the_limit', 64)
        self.assertTrue(result['read'])
        self.assertLess(result['growth'], 2 * 64 * MIB + 24 * MIB)

    def test_a_receive_to_a_directory_has_a_fixed_peak(self):
        small, large = self._run('to_a_directory', 64), self._run('to_a_directory', 128)
        for size, result in ((64, small), (128, large)):
            self.assertGreater(result['wbp'], size * MIB)
            self.assertLess(result['growth'], 32 * MIB)
        self.assertLess(large['growth'] - small['growth'], 8 * MIB)


if __name__ == '__main__':
    unittest.main()
