#!/usr/bin/env python3
"""
VortexDB Build & Task Runner.
Provides a zero-dependency CLI to test, benchmark, run, and verify checksums.

Usage:
  python build.py run      - Start VortexDB Server & Web UI
  python build.py test     - Run automated test suite
  python build.py bench    - Run performance benchmark
  python build.py verify   - Verify zero dependencies (AST + Manifest + SHA-256)
"""

import sys
import os
import subprocess


def run_verify() -> int:
    """Run verification script."""
    verify_script = os.path.join(os.path.dirname(__file__), "verify_build.py")
    return subprocess.call([sys.executable, verify_script])


def run_tests() -> int:
    """Run tests using Python standard unittest."""
    print("[*] Running automated tests with Python unittest...")
    cmd = [sys.executable, "-m", "unittest", "discover", "-s", "tests"]
    return subprocess.call(cmd)


def run_lint() -> int:
    """Run zero-dependency code linter."""
    lint_script = os.path.join(os.path.dirname(__file__), "lint_code.py")
    return subprocess.call([sys.executable, lint_script])


def main():
    """CLI task routing and dispatcher."""
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(0)

    cmd = sys.argv[1].lower()
    if cmd == "run":
        subprocess.call([sys.executable, "vortexdb.py"] + sys.argv[2:])
    elif cmd == "test":
        sys.exit(run_tests())
    elif cmd == "lint":
        sys.exit(run_lint())
    elif cmd == "verify":
        sys.exit(run_verify())
    elif cmd == "bench":
        subprocess.call([sys.executable, "vortexdb.py", "--bench"])
    elif cmd == "cli":
        subprocess.call([sys.executable, "vortexdb.py", "--cli"] + sys.argv[2:])
    else:
        print(f"Unknown command: {cmd}")
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
