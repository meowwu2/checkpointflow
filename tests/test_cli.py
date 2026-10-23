import subprocess
import sys
import unittest


class SmokeTest(unittest.TestCase):
    def test_module_is_runnable_offline(self):
        result = subprocess.run(
            [sys.executable, "-m", "checkpointflow", "--version"],
            check=True, capture_output=True, text=True,
        )
        self.assertIn("0.1.0", result.stdout)
