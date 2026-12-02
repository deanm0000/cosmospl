"""Run static type assertions as part of the test suite."""

import subprocess
import sys
from pathlib import Path


def test_return_type_inference():
    """Check that Cosmos return formats infer their expected types."""
    root = Path(__file__).resolve().parent.parent
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pyright",
            "--pythonpath",
            sys.executable,
            str(root / "tests" / "typecheck_cosmos.py"),
        ],
        cwd=root,
        check=True,
    )
