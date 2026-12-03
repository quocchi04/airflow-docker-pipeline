import importlib
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class ImportTests(unittest.TestCase):
    def test_dag_files_import(self):
        for path in sorted((ROOT / "dags").glob("*.py")):
            with self.subTest(dag_file=path.name):
                spec = importlib.util.spec_from_file_location(path.stem, path)
                spec.loader.exec_module(importlib.util.module_from_spec(spec))

    def test_service_modules_import(self):
        for path in sorted((ROOT / "scripts/services").glob("*.py")):
            with self.subTest(module=path.stem):
                importlib.import_module(f"scripts.services.{path.stem}")
