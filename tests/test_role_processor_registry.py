import unittest
from types import SimpleNamespace
from unittest.mock import Mock,patch

from benchmark.roles.processors.registry import create,ENGINES


class ProcessorRegistryTests(unittest.TestCase):
    def test_native_does_not_require_any_jvm_adapter(self):
        with patch('benchmark.roles.processors.registry.import_module') as importer:
            processor,scope=create('polars')
        self.assertIsNone(processor)
        importer.assert_not_called()
        self.assertIn('Production Python/Polars',scope)

    def test_explicit_engine_constructs_only_its_own_adapter(self):
        for name,(module,class_name,expected_scope) in ENGINES.items():
            with self.subTest(name=name):
                expected=object()
                constructor=Mock(return_value=expected)
                with patch('benchmark.roles.processors.registry.import_module',return_value=SimpleNamespace(**{class_name:constructor})) as importer:
                    actual,scope=create(name)
                self.assertIs(actual,expected)
                self.assertEqual(scope,expected_scope)
                importer.assert_called_once_with('benchmark.roles.processors.'+module)
                constructor.assert_called_once_with()

    def test_unknown_processor_cannot_fall_back_to_native(self):
        with patch('benchmark.roles.processors.registry.import_module') as importer:
            with self.assertRaisesRegex(ValueError,'Unknown processor'):
                create('typo-engine')
        importer.assert_not_called()
