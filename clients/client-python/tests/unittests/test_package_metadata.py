# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Verify core runtime ranges and independently declared storage extras."""

import re
import subprocess
import sys
import tempfile
import unittest
from email.parser import Parser
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name


class TestPackageMetadata(unittest.TestCase):
    """Verify the built package separates core and optional dependencies."""

    def test_core_requirements_and_storage_extras(self):
        """Generated metadata preserves the core and optional dependency contracts."""
        metadata, source_files = self._read_package_metadata()

        self.assertEqual(metadata["Name"], "apache-gravitino")
        self.assertEqual(metadata["Requires-Python"], ">=3.10")
        self._assert_core_requirements(metadata)
        self._assert_source_manifest(source_files)
        self.assertEqual(
            self._requirement_names_for_extra(metadata, "http"), {"urllib3"}
        )
        self._assert_storage_extras(metadata)
        self._assert_runtime_ranges(metadata)

    def _read_package_metadata(self):
        client_root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as egg_base:
            result = subprocess.run(
                [
                    sys.executable,
                    "setup.py",
                    "egg_info",
                    "--egg-base",
                    egg_base,
                ],
                cwd=client_root,
                capture_output=True,
                check=False,
                text=True,
            )
            self.assertEqual(
                result.returncode,
                0,
                result.stdout + result.stderr,
            )

            metadata_files = list(Path(egg_base).glob("*.egg-info/PKG-INFO"))
            self.assertEqual(len(metadata_files), 1)
            metadata_content = metadata_files[0].read_text(encoding="utf-8")
            metadata = Parser().parsestr(metadata_content)
            source_files = set(
                (metadata_files[0].parent / "SOURCES.txt")
                .read_text(encoding="utf-8")
                .splitlines()
            )
        return metadata, source_files

    def _assert_core_requirements(self, metadata):
        requirements = metadata.get_all("Requires-Dist", [])
        base_requirements = [
            requirement for requirement in requirements if "extra ==" not in requirement
        ]
        base_names = {
            re.split(r"[<>=!~; ]", requirement, maxsplit=1)[0]
            .strip()
            .lower()
            .replace("_", "-")
            for requirement in base_requirements
        }
        self.assertIn("dataclasses-json", base_names)
        self.assertIn("simplejson", base_names)
        self.assertEqual(base_names, {"dataclasses-json", "simplejson", "tzdata"})
        simplejson_requirement = next(
            requirement
            for requirement in base_requirements
            if requirement.startswith("simplejson")
        )
        self.assertIn(">=3.20.1", simplejson_requirement)
        self.assertIn("<5", simplejson_requirement)
        dataclasses_requirement = next(
            requirement
            for requirement in base_requirements
            if requirement.startswith("dataclasses-json")
        )
        self.assertIn(">=0.6.7", dataclasses_requirement)
        self.assertIn("<0.7", dataclasses_requirement)
        tzdata_requirement = next(
            requirement
            for requirement in base_requirements
            if requirement.startswith("tzdata")
        )
        self.assertIn(">=2024.1", tzdata_requirement)
        for optional_name in (
            "black",
            "cachetools",
            "fsspec",
            "gcsfs",
            "adlfs",
            "ossfs",
            "pyarrow",
            "pre-commit",
            "readerwriterlock",
            "requests",
            "s3fs",
            "flake8",
        ):
            with self.subTest(requirement=optional_name):
                self.assertNotIn(optional_name, base_names)

        extras = set(metadata.get_all("Provides-Extra", []))
        self.assertTrue(
            {
                "dev",
                "http",
                "lance",
                "gvfs",
                "hdfs",
                "s3",
                "gcs",
                "oss",
                "azure",
                "storage",
            }.issubset(extras)
        )

    def _assert_source_manifest(self, source_files):
        for requirements_file in (
            "pyproject.toml",
            "requirements.txt",
            "requirements-http.txt",
            "requirements-dev.txt",
            "requirements-gvfs.txt",
            "requirements-hdfs.txt",
            "requirements-s3.txt",
            "requirements-gcs.txt",
            "requirements-oss.txt",
            "requirements-azure.txt",
            "requirements-lance.txt",
        ):
            with self.subTest(source=requirements_file):
                self.assertIn(requirements_file, source_files)

    def _assert_storage_extras(self, metadata):
        shared_gvfs_requirements = {"cachetools", "fsspec", "readerwriterlock"}
        gvfs_requirements = self._requirement_names_for_extra(metadata, "gvfs")
        self.assertTrue(shared_gvfs_requirements.issubset(gvfs_requirements))
        self.assertTrue(
            gvfs_requirements.isdisjoint({"pyarrow", "s3fs", "gcsfs", "ossfs", "adlfs"})
        )

        for extra_name, provider in (
            ("hdfs", "pyarrow"),
            ("s3", "s3fs"),
            ("gcs", "gcsfs"),
            ("oss", "ossfs"),
            ("azure", "adlfs"),
        ):
            with self.subTest(extra=extra_name):
                extra_requirements = self._requirement_names_for_extra(
                    metadata, extra_name
                )
                self.assertTrue(shared_gvfs_requirements.issubset(extra_requirements))
                self.assertIn(provider, extra_requirements)

        storage_requirements = self._requirement_names_for_extra(metadata, "storage")
        self.assertTrue(
            shared_gvfs_requirements.union(
                {"pyarrow", "s3fs", "gcsfs", "ossfs", "adlfs"}
            ).issubset(storage_requirements)
        )

    def _assert_runtime_ranges(self, metadata):
        """Generated requirements retain accepted points and reject boundary violations."""
        version_points = {
            "dataclasses-json": (("0.6.7",), ("0.6.6", "0.7.0")),
            "simplejson": (("3.20.1", "4.2.0", "4.3.0"), ("3.20.0", "5.0.0")),
            "tzdata": (("2024.1", "2026.6"), ("2024.0",)),
            "urllib3": (("2.8.1",), ("2.8.0", "3.0.0")),
            "cachetools": (("7.1.4", "7.2.7"), ("7.1.3", "8.0.0")),
            "fsspec": (("2023.12.1", "2026.9.0"), ("2023.12.0",)),
            "readerwriterlock": (("1.0.9", "1.0.10"), ("1.0.8", "2.0.0")),
            "pyarrow": (("17.0.0", "26.0.1"), ("16.1.0", "27.0.0")),
            "s3fs": (("2023.12.1", "2026.9.0"), ("2023.12.0",)),
            "gcsfs": (("2023.12.1", "2026.10.1"), ("2023.12.0",)),
            "ossfs": (("2025.5.0",), ("2025.4.0",)),
            "adlfs": (("2026.2.0", "2026.8.0"), ("2026.1.0",)),
            "ray": (("2.55.1", "2.59.0", "2.60.0"), ("2.55.0",)),
            "lance-ray": (("0.3.0", "0.5.0", "0.5.1"), ("0.2.0", "1.0.0")),
        }
        requirements = [
            Requirement(value)
            for value in metadata.get_all("Requires-Dist", [])
            if 'extra == "dev"' not in value
        ]
        self.assertEqual(
            {canonicalize_name(requirement.name) for requirement in requirements},
            set(version_points),
        )
        for requirement in requirements:
            with self.subTest(requirement=str(requirement)):
                if requirement.name == "urllib3":
                    self.assertEqual(str(requirement.marker), 'extra == "http"')
                for specifier in requirement.specifier:
                    self.assertNotIn(specifier.operator, ("==", "==="))
                allowed, rejected = version_points[canonicalize_name(requirement.name)]
                for version in allowed:
                    self.assertIn(version, requirement.specifier)
                for version in rejected:
                    self.assertNotIn(version, requirement.specifier)

    @staticmethod
    def _requirement_names_for_extra(metadata, extra_name):
        extra_requirements = [
            requirement
            for requirement in metadata.get_all("Requires-Dist", [])
            if f'extra == "{extra_name}"' in requirement
        ]
        return {
            re.split(r"[<>=!~; ]", requirement, maxsplit=1)[0]
            .strip()
            .lower()
            .replace("_", "-")
            for requirement in extra_requirements
        }
