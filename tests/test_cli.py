import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def test_acceptance_command_writes_summary_and_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            artifacts = Path(tmp) / "artifacts"
            completed = subprocess.run(
                [sys.executable, "run_validator.py", "acceptance", "--artifacts-dir", str(artifacts)],
                cwd=ROOT,
                text=True,
                capture_output=True,
                timeout=60,
            )
            self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
            summary = json.loads((artifacts / "acceptance-summary.json").read_text(encoding="utf-8"))
            report = json.loads((artifacts / "node-lease-partition-report.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["verdict"], "PASS")
            self.assertEqual(report["summary"]["failed_gates"], 0)
            self.assertGreaterEqual(report["summary"]["total_gates"], 40)

    def test_run_partition_command_outputs_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "partition.json"
            completed = subprocess.run(
                [sys.executable, "run_validator.py", "run", "--scenario", "partition", "--output", str(output)],
                cwd=ROOT,
                text=True,
                capture_output=True,
                timeout=60,
            )
            self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["metrics"]["wrong_evictions"], 0)

    def test_validate_trace_example_detects_unsafe_trace(self) -> None:
        example = ROOT / "examples" / "naive-events.json"
        if not example.exists():
            self.skipTest("naive event example is generated after tests are authored")
        completed = subprocess.run(
            [sys.executable, "run_validator.py", "validate-trace", str(example)],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=60,
        )
        self.assertNotEqual(completed.returncode, 0)
        payload = json.loads(completed.stdout)
        self.assertFalse(payload["ok"])
        self.assertGreaterEqual(payload["metrics"]["wrong_evictions"], 1)


if __name__ == "__main__":
    unittest.main()
