#!/usr/bin/env python3
"""
VortexDB Zero-Dependency Code Quality & Style Linter.
Checks syntax, line lengths, docstrings, and code conventions using standard library only.
"""

import ast
import os
import sys

MAX_LINE_LENGTH = 150


def lint_file(file_path: str) -> list[str]:
    """Lint a single python file and return any warnings/errors."""
    issues = []
    rel_path = os.path.relpath(file_path)

    with open(file_path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    in_multiline_str = False
    for idx, line in enumerate(lines, 1):
        stripped = line.rstrip("\r\n")
        # Track multiline docstrings / template strings
        if '"""' in stripped or "'''" in stripped:
            count = stripped.count('"""') + stripped.count("'''")
            if count % 2 != 0:
                in_multiline_str = not in_multiline_str

        # Check line length for normal code outside large HTML templates
        if not in_multiline_str and len(stripped) > MAX_LINE_LENGTH:
            # Allow banner comments or long URLs
            if not stripped.strip().startswith("#") and "http" not in stripped:
                issues.append(f"{rel_path}:{idx}: Line length {len(stripped)} > {MAX_LINE_LENGTH}")

    # AST syntax and docstring checks
    try:
        content = "".join(lines)
        tree = ast.parse(content, filename=file_path)
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                # Ignore private functions and test fixtures
                if (
                    not node.name.startswith("_")
                    and node.name not in ("setUpClass", "tearDownClass", "setUp", "tearDown")
                    and not ast.get_docstring(node)
                ):
                    issues.append(f"{rel_path}:{node.lineno}: Missing docstring for '{node.name}'")
    except SyntaxError as e:
        issues.append(f"{rel_path}:{e.lineno}: Syntax error: {e.msg}")

    return issues


def run_lint() -> bool:
    """Run linter across all project python files."""
    base_dir = os.path.abspath(os.path.dirname(__file__))
    all_issues = []

    print("[*] Running VortexDB Zero-Dependency Linter...")
    for root, _, files in os.walk(base_dir):
        ignored = [".git", "__pycache__", ".gemini", ".vscode", "data"]
        if any(item in root for item in ignored):
            continue
        for file in files:
            if file.endswith(".py"):
                file_path = os.path.join(root, file)
                issues = lint_file(file_path)
                all_issues.extend(issues)

    if all_issues:
        print(f"[!] Linting found {len(all_issues)} issue(s):")
        for issue in all_issues:
            print(f"  - {issue}")
        return False
    else:
        print("[+] All Python files passed style, length, and docstring checks!")
        return True


if __name__ == "__main__":
    success = run_lint()
    sys.exit(0 if success else 1)
