import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import zipfile
from a2.config import atomic_json
from benchmark.roles.artifact_io import export_evidence, hydrate_evidence, sha256, native_path


class ArtifactIOTests(unittest.TestCase):
    def test_roundtrip_hydration_and_hash_guard(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, target = root/'linux/trial', root/'experiment/runs/trial'
            (source/'nested').mkdir(parents=True)
            (source/'result.json').write_text('{"status":"passed"}')
            (source/'nested/data.bin').write_bytes(b'payload'*100)
            export_evidence(source, target)
            self.assertTrue((target/'result.json').exists())
            self.assertFalse((target/'nested/data.bin').exists())
            self.assertTrue(hydrate_evidence(target))
            self.assertEqual((target/'nested/data.bin').read_bytes(), b'payload'*100)
            self.assertTrue(hydrate_evidence(target))
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, target = root/'linux/trial', root/'experiment/runs/trial'
            source.mkdir(parents=True)
            (source/'result.json').write_text('{}')
            manifest = export_evidence(source, target)
            archive = target.parents[1]/manifest['archive_relative_to_experiment']
            with archive.open('ab') as stream:
                stream.write(b'changed')
            with self.assertRaises(AssertionError):
                hydrate_evidence(target)

    def test_long_windows_paths_and_no_zip_traversal(self):
        for entry in ('a/'+'b'*100+'/'+'c'*100+'/data.txt', '../escape.txt'):
            with self.subTest(entry=entry), TemporaryDirectory() as temporary:
                root = Path(temporary)
                target = root/'experiment/runs/trial'
                target.mkdir(parents=True)
                archive = root/'experiment/exports/fixture.zip'
                archive.parent.mkdir()
                with zipfile.ZipFile(archive, 'w') as stream:
                    stream.writestr(entry, b'valid bytes')
                atomic_json(target/'artifact_archive.json', {'archive_relative_to_experiment': 'exports/fixture.zip',
                            'sha256': sha256(archive), 'files': 1})
                if entry.startswith('..'):
                    with self.assertRaises(AssertionError):
                        hydrate_evidence(target)
                    self.assertFalse((target.parent/'escape.txt').exists())
                else:
                    hydrate_evidence(target)
                    self.assertEqual(native_path(target/entry).read_bytes(), b'valid bytes')
                    extracted = target/'a'
                    assert extracted.resolve().is_relative_to(root.resolve())
                    # tempfile's Windows cleanup lacks the long-path prefix.
                    shutil.rmtree(native_path(extracted))
