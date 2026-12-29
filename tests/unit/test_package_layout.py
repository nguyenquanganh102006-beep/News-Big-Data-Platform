"""Offline packaging and CLI checks. No service or data volume is required."""

import ast
from contextlib import redirect_stdout
import io
from pathlib import Path
import runpy
import sys
from unittest import TestCase
from unittest.mock import patch

import news_platform


class LayoutTests(TestCase):
    def test_dependency_boundary(self):
        root = Path(news_platform.__file__).parent
        for path in root.rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_bytes())):
                if isinstance(node, ast.Import):
                    imports = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and not node.level:
                    imports = [node.module]
                else:
                    continue
                for name in imports:
                    self.assertNotIn(
                        name.split(".")[0],
                        {"benchmarks", "phase6", "phase7", "a2", "scripts", "tests"},
                        str(path),
                    )

    def test_help(self):
        for command in (
            "ingestion.collector",
            "streaming.relay",
            "batch.schedule",
            "batch.pipeline",
            "analytics.api",
            "serving.api",
            "storage.backup",
            "storage.compact",
            "storage.integrity",
        ):
            name = "news_platform." + command
            with (
                self.subTest(name=name),
                patch.object(sys, "argv", [name, "--help"]),
                redirect_stdout(io.StringIO()) as output,
            ):
                with self.assertRaises(SystemExit) as result:
                    runpy.run_module(name, run_name="__main__")
                self.assertEqual(result.exception.code, 0)
                self.assertIn("--help", output.getvalue())
