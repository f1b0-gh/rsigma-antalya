"""Service failures must retain provenance and a structured incomplete report."""

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import run
import run_host
import run_iceberg
import run_promotion


class UnavailableService(RuntimeError):
    pass


class MissingServices:
    def __init__(self, output):
        pass

    def __enter__(self):
        raise UnavailableService("deliberate startup refusal")

    def __exit__(self, *error):
        return False


class EntrypointTests(unittest.TestCase):
    def test_promotion_excludes_incompatible_reference_before_timing(self):
        def convert(case, route, *args):
            if route == "pysigma_ch":
                raise NotImplementedError("unsupported cased")
            return {"queries": ["fixture"]}

        def execute(services, case, route, compiled):
            return (2 if route == "pysigma_esql" else 1), {}

        with (
            patch.object(run_promotion, "convert", convert),
            patch.object(run_promotion, "execute", execute),
        ):
            routes, refusals = run_promotion.reference_routes(
                None, SimpleNamespace(kind="detection"), None, 1
            )
        self.assertEqual(list(routes), ["pysigma_lucene"])
        self.assertEqual(refusals["pysigma_ch"]["status"], "conversion_error")
        self.assertEqual(refusals["pysigma_esql"]["status"], "semantic_mismatch")
        self.assertEqual(refusals["pysigma_esql"]["actual"], 2)

    def test_promotion_retains_failed_service_and_sources(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            binary = root / "converter"
            binary.write_bytes(b"fixture")
            args = SimpleNamespace(
                output=root / "results",
                rust=binary,
                baseline=binary,
                scalar=binary,
                sessions=1,
                sizes="8",
                warmups=0,
                repeats=1,
            )
            with patch.object(run_promotion, "ProfiledServices", MissingServices):
                with self.assertRaises(UnavailableService):
                    run_promotion.run(args)
            report = json.loads((args.output / "report.json").read_text())
            self.assertFalse(report["complete"])
            self.assertEqual(
                report["failure"]["causes"][0]["type"], "UnavailableService"
            )
            self.assertTrue(
                (args.output / "sources" / "promotion_profiles.py").exists()
            )

    def test_all_campaigns_retain_startup_refusal_and_sources(self):
        for module in (run, run_host, run_iceberg):
            with (
                self.subTest(module=module.__name__),
                tempfile.TemporaryDirectory() as path,
            ):
                root = Path(path)
                binary = root / "converter"
                binary.write_bytes(b"fixture")
                args = SimpleNamespace(
                    output=root / "results",
                    rust=binary,
                    hybrid=binary,
                    sessions=1,
                    ids="1",
                    sizes="8",
                    warmups=0,
                    repeats=1,
                )
                with patch.object(module, "Services", MissingServices):
                    with self.assertRaises(UnavailableService):
                        module.run(args)
                report = json.loads((args.output / "report.json").read_text())
                self.assertFalse(report["complete"])
                self.assertEqual(
                    report["failure"]["causes"][0]["type"], "UnavailableService"
                )
                self.assertTrue((args.output / "sources" / "harness.py").exists())


if __name__ == "__main__":
    unittest.main()
