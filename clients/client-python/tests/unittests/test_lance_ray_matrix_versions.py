# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import run_lance_ray_matrix as matrix
from scripts.run_lance_ray_matrix import (
    DEFAULT_VERSIONS,
    ensure_venv,
    parse_version_specs,
    venv_dir_for_version,
)

FALLBACK = "lance-namespace==0.7.5"


class TestLanceRayMatrixVersions(unittest.TestCase):
    """Covers --versions parsing for the lance-ray compatibility matrix."""

    def test_paired_entry_pins_its_own_lance_namespace(self):
        specs = parse_version_specs("0.5.0=0.11.1", FALLBACK)

        self.assertEqual(1, len(specs))
        self.assertEqual("0.5.0", specs[0].version)
        self.assertEqual("lance-namespace==0.11.1", specs[0].lance_namespace_spec)

    def test_bare_entry_falls_back_to_default_spec(self):
        specs = parse_version_specs("0.4.2", FALLBACK)

        self.assertEqual("0.4.2", specs[0].version)
        self.assertEqual(FALLBACK, specs[0].lance_namespace_spec)

    def test_mixed_entries_keep_order_and_per_row_pins(self):
        specs = parse_version_specs("0.5.0=0.11.1, 0.4.2 ,0.2.0=0.4.5", FALLBACK)

        self.assertEqual(
            [
                ("0.5.0", "lance-namespace==0.11.1"),
                ("0.4.2", FALLBACK),
                ("0.2.0", "lance-namespace==0.4.5"),
            ],
            [(s.version, s.lance_namespace_spec) for s in specs],
        )

    def test_blank_entries_are_ignored(self):
        specs = parse_version_specs(" , 0.4.2 , ,", FALLBACK)

        self.assertEqual(["0.4.2"], [s.version for s in specs])

    def test_empty_value_yields_no_specs(self):
        self.assertEqual([], parse_version_specs("", FALLBACK))
        self.assertEqual([], parse_version_specs("  ,  ", FALLBACK))

    def test_missing_lance_namespace_version_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            parse_version_specs("0.5.0=", FALLBACK)

        self.assertIn("missing lance-namespace version", str(ctx.exception))

    def test_missing_lance_ray_version_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            parse_version_specs("=0.8.6", FALLBACK)

        self.assertIn("missing lance-ray version", str(ctx.exception))

    def test_duplicate_lance_ray_version_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            parse_version_specs("0.4.2=0.7.5,0.4.2=0.8.6", FALLBACK)

        self.assertIn("duplicate lance-ray version", str(ctx.exception))

    def test_pre_release_and_local_versions_are_accepted(self):
        specs = parse_version_specs(
            "0.5.0rc1,0.5.0.dev0=0.11.1,0.5.0+local.1,1!0.5.0", FALLBACK
        )

        self.assertEqual(
            ["0.5.0rc1", "0.5.0.dev0", "0.5.0+local.1", "1!0.5.0"],
            [s.version for s in specs],
        )

    def test_unsafe_version_path_components_are_rejected(self):
        # Expected behavior from PR 15672 review: reject any version that is
        # not a single safe path component before constructing cache paths.
        bad_versions = (
            "0.5.0/../../unrelated",
            "0.5.0/sub",
            "/tmp/unrelated",
            "0.5.0/",
            "0.5.0\\..\\unrelated",
            "..",
            ".",
            ".0.5.0",
            "0.5.0.",
            "C:0.5.0",
            "0.5.0\x00",
        )
        for bad_version in bad_versions:
            with self.subTest(version=bad_version):
                with self.assertRaisesRegex(ValueError, "single safe path component"):
                    parse_version_specs(bad_version, FALLBACK)
                with self.assertRaisesRegex(ValueError, "single safe path component"):
                    venv_dir_for_version(Path("/tmp/matrix"), bad_version)

    def test_default_versions_parse_to_the_verified_pairings(self):
        # These pairings are the ones measured against a lance-namespace-core
        # 0.11.1 server; see DEFAULT_VERSIONS for why each one is what it is.
        specs = parse_version_specs(",".join(DEFAULT_VERSIONS), FALLBACK)

        self.assertEqual(
            [
                ("0.5.0", "lance-namespace==0.11.1"),
                ("0.4.2", "lance-namespace==0.7.5"),
                ("0.3.0", "lance-namespace==0.7.5"),
                ("0.2.0", "lance-namespace==0.4.5"),
            ],
            [(s.version, s.lance_namespace_spec) for s in specs],
        )

    def test_every_default_row_pins_explicitly(self):
        # A default row that forgot its '=' would silently inherit the
        # fallback pin, which cannot satisfy lance-ray 0.5.0.
        for entry in DEFAULT_VERSIONS:
            self.assertIn("=", entry, f"{entry} carries no lance-namespace pin")


class TestLanceRayMatrixVenv(unittest.TestCase):
    """Covers bootstrap Python probing and stale venv invalidation."""

    def test_recreates_cached_venv_when_python_version_differs(self):
        # Regression for issue 15656: on ubuntu-26.04 default python3 is 3.14,
        # while lance-ray 0.3.0/0.4.2/0.5.0 require >=3.10,<3.14. Switching to
        # another bootstrap Python must discard a cached venv from a different
        # Python minor version and its deps sentinel.
        other_minor = 14 if sys.version_info[:2] != (3, 14) else 12
        with tempfile.TemporaryDirectory() as tmp:
            venv_dir = Path(tmp) / ".venv-0.5.0"
            venv_python = venv_dir / "bin" / "python"
            venv_python.parent.mkdir(parents=True)
            venv_python.write_text(
                f"#!/bin/sh\necho 3.{other_minor}\n", encoding="utf-8"
            )
            venv_python.chmod(0o755)
            sentinel = venv_dir / ".deps-installed-deadbeef"
            sentinel.touch()

            with patch.object(
                matrix,
                "run",
                return_value=subprocess.CompletedProcess([], 0),
            ) as mock_run:
                result = ensure_venv(sys.executable, venv_dir)

            self.assertEqual(venv_python, result)
            self.assertFalse(sentinel.exists())
            mock_run.assert_called_once_with(
                [sys.executable, "-m", "venv", str(venv_dir)]
            )

    def test_reuses_cached_venv_when_python_version_matches(self):
        # Expected behavior: identical (major, minor) preserves cached venvs
        # across repeated matrix runs without invoking `python -m venv`.
        with tempfile.TemporaryDirectory() as tmp:
            venv_dir = Path(tmp) / ".venv-0.5.0"
            venv_python = venv_dir / "bin" / "python"
            venv_python.parent.mkdir(parents=True)
            venv_python.symlink_to(sys.executable)
            sentinel = venv_dir / ".deps-installed-deadbeef"
            sentinel.touch()

            with patch.object(matrix, "run") as mock_run:
                result = ensure_venv(sys.executable, venv_dir)

            self.assertEqual(venv_python, result)
            self.assertTrue(sentinel.exists())
            mock_run.assert_not_called()

    def test_recreates_venv_when_existing_dir_has_broken_python_symlink(self):
        # Expected behavior: a partial venv or broken symlink (exists() == False
        # while venv_dir still exists with a stale sentinel) must be wiped before
        # recreating the venv.
        with tempfile.TemporaryDirectory() as tmp:
            venv_dir = Path(tmp) / ".venv-0.5.0"
            venv_python = venv_dir / "bin" / "python"
            venv_python.parent.mkdir(parents=True)
            venv_python.symlink_to(Path(tmp) / "deleted-python")
            sentinel = venv_dir / ".deps-installed-deadbeef"
            sentinel.touch()

            with patch.object(
                matrix,
                "run",
                return_value=subprocess.CompletedProcess([], 0),
            ) as mock_run:
                result = ensure_venv(sys.executable, venv_dir)

            self.assertEqual(venv_python, result)
            self.assertFalse(sentinel.exists())
            mock_run.assert_called_once_with(
                [sys.executable, "-m", "venv", str(venv_dir)]
            )

    def test_recreates_cached_venv_when_existing_python_is_unusable(self):
        # Expected behavior from issue 15656 and PR 15672 review: an existing
        # venv binary that exits nonzero (even after printing a matching
        # version) or emits malformed, non-ASCII, or undecodable output must be
        # treated as unknown and recreated rather than raising.
        matching = f"{sys.version_info[0]}.{sys.version_info[1]}"
        cases = (
            (
                "nonzero_exit_with_matching_stdout",
                f"#!/bin/sh\necho {matching}\nexit 1\n",
            ),
            ("malformed_stdout", "#!/bin/sh\necho not-a-version\n"),
            ("non_ascii_digits", "#!/bin/sh\nprintf '٣.١٢\\n'\n"),
            ("invalid_utf8_stdout", "#!/bin/sh\nprintf '\\377\\376\\n'\n"),
            (
                "invalid_utf8_stderr_nonzero_exit",
                "#!/bin/sh\nprintf '\\377\\376\\n' >&2\nexit 1\n",
            ),
        )
        for label, script in cases:
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as tmp:
                    venv_dir = Path(tmp) / ".venv-0.5.0"
                    venv_python = venv_dir / "bin" / "python"
                    venv_python.parent.mkdir(parents=True)
                    venv_python.write_text(script, encoding="utf-8")
                    venv_python.chmod(0o755)
                    sentinel = venv_dir / ".deps-installed-deadbeef"
                    sentinel.touch()

                    self.assertIsNone(matrix.python_minor_version(str(venv_python)))
                    with patch.object(
                        matrix,
                        "run",
                        return_value=subprocess.CompletedProcess([], 0),
                    ) as mock_run:
                        result = ensure_venv(sys.executable, venv_dir)

                    self.assertEqual(venv_python, result)
                    self.assertFalse(sentinel.exists())
                    mock_run.assert_called_once_with(
                        [sys.executable, "-m", "venv", str(venv_dir)]
                    )

    def test_raises_when_bootstrap_python_is_unusable(self):
        # Expected behavior: an unrunnable bootstrap interpreter fails fast
        # without invoking `python -m venv`.
        with tempfile.TemporaryDirectory() as tmp:
            venv_dir = Path(tmp) / ".venv-0.5.0"
            with patch.object(matrix, "run") as mock_run:
                with self.assertRaisesRegex(RuntimeError, "not runnable"):
                    ensure_venv("/nonexistent/gravitino-python-binary", venv_dir)
            mock_run.assert_not_called()

    def test_unsafe_version_does_not_delete_unrelated_directory(self):
        # Regression for PR 15672 review: when an earlier row's venv already
        # exists, a version with path separators can resolve outside matrix_dir
        # and recursively delete an unrelated directory before pip validates it.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            matrix_dir = root / "matrix"
            (matrix_dir / ".venv-0.5.0").mkdir(parents=True)

            unrelated_dir = root / "unrelated"
            unrelated_dir.mkdir()
            survivor = unrelated_dir / "keep.txt"
            survivor.write_text("keep", encoding="utf-8")

            gravitino_home = root / "gravitino"
            gravitino_sh = gravitino_home / "bin" / "gravitino.sh"
            gravitino_sh.parent.mkdir(parents=True)
            gravitino_sh.write_text("#!/bin/sh\n", encoding="utf-8")

            for versions_arg in (
                "0.5.0/../../unrelated",
                "0.5.0,0.5.0/../../unrelated",
            ):
                with self.subTest(versions=versions_arg):
                    argv = [
                        "run_lance_ray_matrix.py",
                        "--versions",
                        versions_arg,
                        "--matrix-dir",
                        str(matrix_dir),
                        "--gravitino-home",
                        str(gravitino_home),
                        "--python",
                        sys.executable,
                    ]
                    with patch.object(sys, "argv", argv), patch.object(
                        matrix, "run"
                    ) as mock_run:
                        exit_code = matrix.main()

                    self.assertEqual(2, exit_code)
                    self.assertTrue(unrelated_dir.exists())
                    self.assertTrue(survivor.exists())
                    self.assertEqual("keep", survivor.read_text(encoding="utf-8"))
                    mock_run.assert_not_called()

    def test_venv_dir_for_version_rejects_symlink_escape(self):
        # Expected behavior from PR 15672 review: cached venv resolution must
        # refuse a symlinked venv path pointing outside matrix_dir.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            matrix_dir = root / "matrix"
            matrix_dir.mkdir()
            unrelated_dir = root / "unrelated"
            unrelated_dir.mkdir()
            (matrix_dir / ".venv-0.5.0").symlink_to(unrelated_dir)

            with self.assertRaisesRegex(ValueError, "symlinked venv path"):
                venv_dir_for_version(matrix_dir, "0.5.0")
            self.assertTrue(unrelated_dir.exists())

    def test_python_minor_version_ignores_undecodable_stderr_on_success(self):
        # Expected behavior from PR 15672 review: capturing raw bytes avoids
        # decoding failures on stderr when the probe succeeds with ASCII stdout.
        matching = f"{sys.version_info[0]}.{sys.version_info[1]}"
        with tempfile.TemporaryDirectory() as tmp:
            wrapper = Path(tmp) / "python"
            wrapper.write_text(
                f"#!/bin/sh\nprintf '\\377\\376\\n' >&2\necho {matching}\n",
                encoding="utf-8",
            )
            wrapper.chmod(0o755)

            self.assertEqual(
                (sys.version_info[0], sys.version_info[1]),
                matrix.python_minor_version(str(wrapper)),
            )

    def test_python_minor_version_ignores_pythonioencoding_override(self):
        # Regression for PR 15672 review: setting PYTHONIOENCODING to a BOM or
        # non-ASCII text encoding (such as utf-8-sig or utf-16) must not alter
        # the ASCII version bytes emitted by the probe.
        expected = (sys.version_info[0], sys.version_info[1])
        for encoding in ("utf-8-sig", "utf-16"):
            with self.subTest(encoding=encoding):
                with patch.dict(os.environ, {"PYTHONIOENCODING": encoding}):
                    self.assertEqual(
                        expected,
                        matrix.python_minor_version(sys.executable),
                    )


if __name__ == "__main__":
    unittest.main()
