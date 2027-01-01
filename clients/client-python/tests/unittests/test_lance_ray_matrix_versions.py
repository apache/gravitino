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

import json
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
    PythonIdentity,
    ensure_venv,
    install_deps,
    parse_version_specs,
    probe_python,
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
        # Reject any version that is not a single safe path component before
        # constructing cache paths.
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


def _sh_single_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def _write_python_wrapper(
    target: Path,
    *,
    major: int = 3,
    minor: int = 12,
    micro: int = 8,
    base_prefix: str = "/usr",
    base_exec_prefix: str | None = None,
    abiflags: str = "",
    implementation: str = "cpython",
) -> Path:
    exec_prefix = base_prefix if base_exec_prefix is None else base_exec_prefix
    runner_code = (
        "import sys; "
        f"sys.version_info = ({major}, {minor}, {micro}); "
        f"sys.base_prefix = {base_prefix!r}; "
        f"sys.base_exec_prefix = {exec_prefix!r}; "
        f"sys.abiflags = {abiflags!r}; "
        f"sys.implementation.name = {implementation!r}; "
        "exec(sys.argv[1], {})"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        "#!/bin/sh\n"
        '[ "$1" = "-c" ] || exit 2\n'
        f"exec {_sh_single_quote(sys.executable)} -c "
        f'{_sh_single_quote(runner_code)} "$2"\n',
        encoding="utf-8",
    )
    target.chmod(0o755)
    return target


class TestLanceRayMatrixVenv(unittest.TestCase):
    """Covers bootstrap Python probing and stale venv invalidation."""

    def test_recreates_cached_venv_when_python_version_differs(self):
        # Switching to a bootstrap Python with a different minor version must
        # discard the cached venv and its dependency sentinel before recreating.
        other_minor = 14 if sys.version_info[:2] != (3, 14) else 12
        with tempfile.TemporaryDirectory() as tmp:
            venv_dir = Path(tmp) / ".venv-0.5.0"
            venv_python = venv_dir / "bin" / "python"
            _write_python_wrapper(
                venv_python,
                major=3,
                minor=other_minor,
                micro=0,
                base_prefix="/usr",
            )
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

    def test_recreates_cached_venv_when_installation_differs_with_same_minor_version(
        self,
    ):
        # Switching between two Python installations that report the same minor
        # version (such as system Python 3.12 and Miniforge Python 3.12) must
        # discard the old venv and its dependency sentinel, rebuild under the
        # new bootstrap, reinstall dependencies, and reuse on subsequent runs.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "system-prefix").mkdir()
            (root / "miniforge-prefix").mkdir()
            system_python = _write_python_wrapper(
                root / "system" / "bin" / "python3.12",
                major=3,
                minor=12,
                micro=8,
                base_prefix=str(root / "system-prefix"),
            )
            miniforge_python = _write_python_wrapper(
                root / "miniforge" / "envs" / "python-3.12" / "bin" / "python",
                major=3,
                minor=12,
                micro=8,
                base_prefix=str(root / "miniforge-prefix"),
            )

            venv_dir = root / ".venv-0.5.0"
            venv_python = venv_dir / "bin" / "python"
            venv_python.parent.mkdir(parents=True)
            venv_python.symlink_to(system_python)
            sentinel = matrix._deps_sentinel(  # pylint: disable=protected-access
                venv_dir, "0.5.0", "ray==2.59.0", "lance-namespace==0.11.1"
            )
            sentinel.touch()

            # Repeated run with the same installation reuses both venv and sentinel.
            with patch.object(matrix, "run") as mock_run:
                reused = ensure_venv(str(system_python), venv_dir)
                install_deps(
                    reused, venv_dir, "0.5.0", "ray==2.59.0", "lance-namespace==0.11.1"
                )
            self.assertEqual(venv_python, reused)
            self.assertTrue(sentinel.exists())
            mock_run.assert_not_called()

            # Switching to Miniforge Python 3.12 wipes the system-backed venv
            # and sentinel, recreates the venv, and reinstalls dependencies.
            def fake_run(cmd, **_kwargs):
                if cmd[1:3] == ["-m", "venv"]:
                    self.assertFalse(venv_dir.exists())
                    venv_python.parent.mkdir(parents=True)
                    venv_python.symlink_to(miniforge_python)
                return subprocess.CompletedProcess(cmd, 0)

            with patch.object(matrix, "run", side_effect=fake_run) as mock_run:
                rebuilt = ensure_venv(str(miniforge_python), venv_dir)
                self.assertFalse(sentinel.exists())
                install_deps(
                    rebuilt, venv_dir, "0.5.0", "ray==2.59.0", "lance-namespace==0.11.1"
                )

            self.assertEqual(venv_python, rebuilt)
            self.assertEqual(
                probe_python(str(miniforge_python)),
                probe_python(str(venv_python)),
            )
            self.assertEqual(
                [str(miniforge_python), "-m", "venv", str(venv_dir)],
                mock_run.call_args_list[0].args[0],
            )
            self.assertEqual(4, mock_run.call_count)
            self.assertTrue(sentinel.exists())

            # Next run with Miniforge Python 3.12 reuses the rebuilt cache.
            with patch.object(matrix, "run") as mock_run:
                reused = ensure_venv(str(miniforge_python), venv_dir)
                install_deps(
                    reused, venv_dir, "0.5.0", "ray==2.59.0", "lance-namespace==0.11.1"
                )
            self.assertEqual(venv_python, reused)
            self.assertTrue(sentinel.exists())
            mock_run.assert_not_called()

    def test_recreates_cached_venv_when_same_prefix_identity_fields_differ(self):
        # Even within the same minor version and base_prefix, changes to
        # base_exec_prefix, micro version, abiflags, or implementation must
        # invalidate the cached venv.
        cases = (
            ("different_base_exec_prefix", {"base_exec_prefix": "alt"}),
            ("different_micro_version", {"micro": 3}),
            ("different_abiflags", {"abiflags": "d"}),
            ("different_implementation", {"implementation": "pypy"}),
        )
        for label, overrides in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "prefix").mkdir()
                (root / "exec-prefix-alt").mkdir()
                cached_python = _write_python_wrapper(
                    root / "cached" / "python",
                    major=3,
                    minor=12,
                    micro=8,
                    base_prefix=str(root / "prefix"),
                    base_exec_prefix=str(root / "prefix"),
                    abiflags="",
                    implementation="cpython",
                )
                next_python = _write_python_wrapper(
                    root / "next" / "python",
                    major=3,
                    minor=12,
                    micro=overrides.get("micro", 8),
                    base_prefix=str(root / "prefix"),
                    base_exec_prefix=str(
                        root / "exec-prefix-alt"
                        if overrides.get("base_exec_prefix") == "alt"
                        else root / "prefix"
                    ),
                    abiflags=overrides.get("abiflags", ""),
                    implementation=overrides.get("implementation", "cpython"),
                )
                venv_dir = root / ".venv-0.5.0"
                venv_python = venv_dir / "bin" / "python"
                venv_python.parent.mkdir(parents=True)
                venv_python.symlink_to(cached_python)
                sentinel = venv_dir / ".deps-installed-deadbeef"
                sentinel.touch()

                with patch.object(
                    matrix,
                    "run",
                    return_value=subprocess.CompletedProcess([], 0),
                ) as mock_run:
                    result = ensure_venv(str(next_python), venv_dir)

                self.assertEqual(venv_python, result)
                self.assertFalse(sentinel.exists())
                mock_run.assert_called_once_with(
                    [str(next_python), "-m", "venv", str(venv_dir)]
                )

    def test_reuses_cached_venv_for_same_installation_and_symlink_aliases(self):
        # A real venv created from the bootstrap installation must be reused
        # across direct paths, symlinked interpreter aliases, and a venv
        # interpreter backed by the same base installation.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            venv_dir = root / ".venv-0.5.0"
            subprocess.run(
                [sys.executable, "-m", "venv", "--without-pip", str(venv_dir)],
                check=True,
                capture_output=True,
            )
            venv_python = venv_dir / "bin" / "python"
            sentinel = venv_dir / ".deps-installed-deadbeef"
            sentinel.touch()

            alias_python = root / "alias-bin" / "python"
            alias_python.parent.mkdir()
            alias_python.symlink_to(sys.executable)

            other_venv_dir = root / "caller-venv"
            subprocess.run(
                [sys.executable, "-m", "venv", "--without-pip", str(other_venv_dir)],
                check=True,
                capture_output=True,
            )
            other_venv_python = other_venv_dir / "bin" / "python"

            for bootstrap in (
                sys.executable,
                str(alias_python),
                str(other_venv_python),
            ):
                with self.subTest(bootstrap=bootstrap):
                    with patch.object(matrix, "run") as mock_run:
                        result = ensure_venv(bootstrap, venv_dir)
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
        # A cached venv binary that cannot execute, exits nonzero, emits legacy
        # or malformed JSON, has invalid field types, or writes non-ASCII or
        # undecodable stdout must be treated as unusable and recreated.
        expected = probe_python(sys.executable)
        self.assertIsNotNone(expected)
        valid_payload = json.dumps(
            {
                "major": expected.major,
                "minor": expected.minor,
                "micro": expected.micro,
                "base_prefix": expected.base_prefix,
                "base_exec_prefix": expected.base_exec_prefix,
                "abiflags": expected.abiflags,
                "implementation": expected.implementation,
            },
            ensure_ascii=True,
        )
        base_payload = {
            "major": 3,
            "minor": 12,
            "micro": 8,
            "base_prefix": "/usr",
            "base_exec_prefix": "/usr",
            "abiflags": "",
            "implementation": "cpython",
        }

        def json_script(**overrides: object) -> str:
            payload = json.dumps({**base_payload, **overrides}, ensure_ascii=True)
            return f"#!/bin/sh\nprintf '%s\\n' {_sh_single_quote(payload)}\n"

        cases = (
            (
                "nonzero_exit_with_matching_stdout",
                f"#!/bin/sh\nprintf '%s\\n' {_sh_single_quote(valid_payload)}\nexit 1\n",
                0o755,
            ),
            (
                "non_executable_python",
                f"#!/bin/sh\nprintf '%s\\n' {_sh_single_quote(valid_payload)}\n",
                0o644,
            ),
            ("empty_executable", "", 0o755),
            ("silent_exit_zero", "#!/bin/sh\nexit 0\n", 0o755),
            (
                "legacy_minor_version_stdout",
                f"#!/bin/sh\necho {expected.major}.{expected.minor}\n",
                0o755,
            ),
            ("malformed_stdout", "#!/bin/sh\necho not-a-version\n", 0o755),
            (
                "trailing_garbage_after_json",
                f"#!/bin/sh\nprintf '%s\\nextra\\n' {_sh_single_quote(valid_payload)}\n",
                0o755,
            ),
            (
                "json_missing_keys",
                '#!/bin/sh\nprintf \'{"major": 3, "minor": 12}\\n\'\n',
                0o755,
            ),
            ("json_extra_keys", json_script(extra=1), 0o755),
            ("json_bool_version", json_script(major=True), 0o755),
            ("json_negative_version", json_script(minor=-1), 0o755),
            ("json_empty_base_prefix", json_script(base_prefix=""), 0o755),
            (
                "json_relative_base_prefix",
                json_script(base_prefix="relative/python"),
                0o755,
            ),
            ("json_nul_in_prefix", json_script(base_prefix="/usr\x00bad"), 0o755),
            ("non_ascii_digits", "#!/bin/sh\nprintf '٣.١٢\\n'\n", 0o755),
            ("invalid_utf8_stdout", "#!/bin/sh\nprintf '\\377\\376\\n'\n", 0o755),
            (
                "invalid_utf8_stderr_nonzero_exit",
                "#!/bin/sh\nprintf '\\377\\376\\n' >&2\nexit 1\n",
                0o755,
            ),
        )
        for label, script, mode in cases:
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as tmp:
                    venv_dir = Path(tmp) / ".venv-0.5.0"
                    venv_python = venv_dir / "bin" / "python"
                    venv_python.parent.mkdir(parents=True)
                    venv_python.write_text(script, encoding="utf-8")
                    venv_python.chmod(mode)
                    sentinel = venv_dir / ".deps-installed-deadbeef"
                    sentinel.touch()

                    self.assertIsNone(probe_python(str(venv_python)))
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
        # When an earlier row's venv already exists, a version containing path
        # separators must be rejected before cache paths are built so unrelated
        # directories survive intact.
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
        # Cached venv resolution must refuse a symlinked venv path pointing
        # outside matrix_dir.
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

    def test_probe_python_ignores_undecodable_stderr_on_success(self):
        # Capturing raw bytes avoids decoding failures on stderr when the probe
        # succeeds with valid ASCII JSON on stdout.
        expected = probe_python(sys.executable)
        self.assertIsNotNone(expected)
        with tempfile.TemporaryDirectory() as tmp:
            wrapper = Path(tmp) / "python"
            wrapper.write_text(
                "#!/bin/sh\n"
                "printf '\\377\\376\\n' >&2\n"
                f'exec {_sh_single_quote(sys.executable)} "$@"\n',
                encoding="utf-8",
            )
            wrapper.chmod(0o755)

            self.assertEqual(expected, probe_python(str(wrapper)))

    def test_probe_python_ignores_pythonioencoding_override(self):
        # Setting PYTHONIOENCODING to a BOM or non-ASCII text encoding must not
        # alter the raw ASCII JSON bytes emitted by the probe.
        expected = PythonIdentity(
            major=sys.version_info[0],
            minor=sys.version_info[1],
            micro=sys.version_info[2],
            base_prefix=os.path.realpath(sys.base_prefix),
            base_exec_prefix=os.path.realpath(sys.base_exec_prefix),
            abiflags=getattr(sys, "abiflags", ""),
            implementation=sys.implementation.name,
        )
        for encoding in ("utf-8-sig", "utf-16"):
            with self.subTest(encoding=encoding):
                with patch.dict(os.environ, {"PYTHONIOENCODING": encoding}):
                    self.assertEqual(expected, probe_python(sys.executable))

    def test_probe_python_reports_distinct_identity_fields_and_non_ascii_paths(self):
        # Executing the real probe code reports distinct canonicalized
        # base_prefix and base_exec_prefix (including symlinked non-ASCII
        # paths), non-empty abiflags, and non-cpython implementation names even
        # under a non-ASCII PYTHONIOENCODING override.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            unicode_prefix = root / "测试-miniforge" / "envs" / "python-3.12"
            unicode_exec_prefix = root / "测试-exec" / "lib64"
            unicode_prefix.mkdir(parents=True)
            unicode_exec_prefix.mkdir(parents=True)
            symlink_prefix = root / "prefix-link"
            symlink_exec_prefix = root / "exec-prefix-link"
            symlink_prefix.symlink_to(unicode_prefix)
            symlink_exec_prefix.symlink_to(unicode_exec_prefix)

            wrapper = _write_python_wrapper(
                root / "python",
                major=3,
                minor=12,
                micro=9,
                base_prefix=str(symlink_prefix),
                base_exec_prefix=str(symlink_exec_prefix),
                abiflags="dt",
                implementation="pypy",
            )

            with patch.dict(os.environ, {"PYTHONIOENCODING": "utf-16"}):
                identity = probe_python(str(wrapper))

            self.assertEqual(
                PythonIdentity(
                    major=3,
                    minor=12,
                    micro=9,
                    base_prefix=os.path.realpath(str(unicode_prefix)),
                    base_exec_prefix=os.path.realpath(str(unicode_exec_prefix)),
                    abiflags="dt",
                    implementation="pypy",
                ),
                identity,
            )


if __name__ == "__main__":
    unittest.main()
