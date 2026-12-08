"""Deliberately failing branch-protection probe; never merge."""
import unittest

class ProtectionProbe(unittest.TestCase):
    def test_intentional_failure(self):
        self.fail("Intentional protection check: this PR must remain unmergeable")
