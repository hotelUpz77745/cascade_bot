# ============================================================
# FILE: tests/test_architecture_integrity.py
# ROLE: Automated enforcement of Samsonov Development Protocol (headers, <=600 LOC, 0 inline imports, secrets)
# ============================================================

from __future__ import annotations

import ast
import json
import subprocess
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MAX_ALLOWED_LINES = 600


def _iter_project_py_files() -> list[Path]:
    out: list[Path] = []
    for path in sorted(PROJECT_ROOT.rglob("*.py")):
        rel_parts = path.relative_to(PROJECT_ROOT).parts
        if any(p in (".git", "__pycache__", ".venv", "venv") for p in rel_parts):
            continue
        out.append(path)
    return out


class TestArchitectureIntegrity(unittest.TestCase):
    """Validates repository compliance with Samsonov Protocol Rules 3, 4, 5, 9, and 10."""

    def test_all_python_files_have_single_header_and_respect_line_limit(self) -> None:
        py_files = _iter_project_py_files()
        self.assertGreaterEqual(len(py_files), 20, "Expected modular codebase with >= 20 Python files")

        for path in py_files:
            rel = path.relative_to(PROJECT_ROOT).as_posix()
            text = path.read_text(encoding="utf-8")
            lines = text.splitlines()
            self.assertLessEqual(
                len(lines),
                MAX_ALLOWED_LINES,
                f"Protocol Rule 10 violation: {rel} has {len(lines)} lines (> {MAX_ALLOWED_LINES})",
            )
            header_slice = "\n".join(lines[:6])
            self.assertIn("# FILE:", header_slice, f"Missing '# FILE:' header in {rel}")
            self.assertIn("# ROLE:", header_slice, f"Missing '# ROLE:' header in {rel}")
            file_tag_count = sum(1 for ln in lines[:12] if ln.startswith("# FILE:"))
            self.assertEqual(file_tag_count, 1, f"Duplicated '# FILE:' header in {rel}")

    def test_zero_inline_imports_in_production_modules(self) -> None:
        for path in _iter_project_py_files():
            rel = path.relative_to(PROJECT_ROOT).as_posix()
            if rel.startswith("tests/"):
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel)
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for child in ast.walk(node):
                        if isinstance(child, (ast.Import, ast.ImportFrom)):
                            self.fail(f"Protocol Rule 3.1 violation: inline import in {rel}:{child.lineno}")

    def test_env_is_never_tracked_by_git(self) -> None:
        res = subprocess.run(
            ["git", "-C", str(PROJECT_ROOT), "ls-files"],
            capture_output=True,
            text=True,
            check=True,
        )
        tracked = {line.strip() for line in res.stdout.splitlines() if line.strip()}
        self.assertNotIn(".env", tracked, "SECURITY VIOLATION: .env must never be tracked by git")
        self.assertIn(".env.example", tracked)

    def test_cfg_json_unit_naming_discipline(self) -> None:
        cfg_files = list((PROJECT_ROOT / "CFG").rglob("*.json"))
        self.assertGreaterEqual(len(cfg_files), 2)

        def _walk_check(obj: object, prefix: str) -> None:
            if isinstance(obj, dict):
                for key, val in obj.items():
                    if key.startswith("_"):
                        continue
                    full_key = f"{prefix}.{key}" if prefix else key
                    if isinstance(val, (int, float)) and not isinstance(val, bool):
                        if key.endswith("_ratio") or key.endswith("_rate"):
                            self.assertLessEqual(
                                abs(float(val)),
                                1.0,
                                f"Protocol Rule 5 violation: {full_key}={val} looks like percent, not fraction",
                            )
                    _walk_check(val, full_key)

        for cfg_path in cfg_files:
            if "runtime" in cfg_path.parts:
                continue
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
            _walk_check(data, cfg_path.name)


if __name__ == "__main__":
    unittest.main()
