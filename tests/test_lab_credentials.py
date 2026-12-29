"""Spotlite-only credential initialization and file safety."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from spotlite import Settings
from spotlite.errors import ConfigurationError
from spotlite.lab.credentials import initialize
from spotlite.lab.server import _env_file


class LocalSetup(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / ".env.example").write_text((Path(__file__).parents[1]/".env.example").read_text())
        self.env = self.root / ".env"

    def test_creates_owner_only_project_file_and_respects_process_environment(self):
        values = iter(["id", "example-secret", "contract", ""])
        initialize(self.root, lambda label: next(values))
        self.assertEqual(self.env.stat().st_mode & 0o777, 0o600)
        with patch.dict(os.environ, {"SATELLOGIC_CONTRACT_ID":"override"}, clear=True):
            config = Settings.from_env(_env_file(self.env))
            config.validate_api()
            self.assertEqual(config.contract_id, "override")
            self.assertEqual(config.key_secret, "example-secret")
            self.assertNotIn("example-secret", repr(config))
        with self.assertRaises(ConfigurationError):
            initialize(self.root, lambda label: self.fail("Should not prompt"))

    def test_invalid_input_leaves_no_file_or_secret(self):
        for secret in ("", "bad\nEXTRA=secret", "bad\rvalue"):
            values = iter(["id", secret, "contract", ""])
            with self.assertRaises(ConfigurationError):
                initialize(self.root, lambda label: next(values))
            self.assertFalse(self.env.exists())

    def test_preserves_existing_unrelated_settings(self):
        self.env.write_text("OTHER=value")
        self.env.chmod(0o600)
        values = iter(["id", "example-secret", "contract", ""])
        initialize(self.root, lambda label: next(values))
        self.assertTrue(self.env.read_text().startswith("OTHER=value\n"))
        self.assertEqual(self.env.stat().st_mode & 0o777, 0o600)
        with patch.dict(os.environ, {}, clear=True):
            env = _env_file(self.env)
            self.assertNotIn("OTHER", env)
            Settings.from_env(env).validate_api()

    def test_refuses_dangling_symlink(self):
        self.env.symlink_to(self.root / "other")
        with self.assertRaises(ConfigurationError):
            initialize(self.root, lambda label: self.fail("Should not prompt"))
        self.assertFalse((self.root/"other").exists())

    def test_sdk_file_only_mode_and_no_evaluation(self):
        self.env.write_text("export SATELLOGIC_KEY_ID='abc'\n"
                            "SATELLOGIC_KEY_SECRET=literal$HOME==\n"
                            "SATELLOGIC_CONTRACT_ID=mine\n"
                            "OTHER=value\n")
        with patch.dict(os.environ, {"SATELLOGIC_CONTRACT_ID":"override", "OPENAI_API_KEY":"extra"}, clear=True):
            config = Settings.from_env_file(self.env, env={})
            config.validate_api()
            self.assertEqual(config.contract_id, "mine")
            self.assertEqual(config.key_secret, "literal$HOME==")
            self.assertFalse(config.openai_api_key)
            self.assertNotIn("SATELLOGIC_KEY_ID", os.environ)
            self.assertNotIn("OTHER", _env_file(self.env))
            self.assertEqual(Settings.from_env_file(self.env), Settings.from_env(_env_file(self.env)))

    def test_reader_rejects_unsafe_or_malformed_files_without_disclosing_values(self):
        for raw in (b"SECRET=should-never-print\xff",
                    b"SECRET=should-never-print\0", b"Z" * (128*1024+1)):
            self.env.write_bytes(raw)
            with self.assertRaises(ConfigurationError) as exc:
                Settings.from_env_file(self.env, env={})
            self.assertNotIn("should-never-print", str(exc.exception))
        alias = self.root / "alternate"
        alias.symlink_to(self.env)
        self.env.write_text("SATELLOGIC_KEY_SECRET=test\n")
        for path in (alias, self.root, self.root/"not-present"):
            with self.assertRaises(ConfigurationError):
                Settings.from_env_file(path, env={})

    def test_cli_explicit_config_and_redacted_errors(self):
        from contextlib import redirect_stderr, redirect_stdout
        from io import StringIO
        from spotlite.cli import main
        self.env.write_text("SATELLOGIC_KEY_ID=client\nSATELLOGIC_KEY_SECRET=do-not-print\n"
                            "SATELLOGIC_CONTRACT_ID=private-contract\n")
        stdout, stderr = StringIO(), StringIO()
        with patch.dict(os.environ, {}, clear=True), patch("spotlite.cli.SatellogicClient") as client, \
                redirect_stdout(stdout), redirect_stderr(stderr):
            client.return_value.__enter__.return_value.outcome.return_value = []
            self.assertEqual(main(["outcome", "demo", "--env-file", str(self.env)]), 0)
            settings = client.call_args.args[0]
            settings.validate_api()
            self.assertEqual(settings.key_secret, "do-not-print")
            self.assertEqual(settings.contract_id, "private-contract")
            self.env.write_bytes(b"SATELLOGIC_KEY_SECRET=do-not-print\x00")
            self.assertEqual(main(["outcome", "demo", "--env-file", str(self.env)]), 1)
            self.assertEqual(client.call_count, 1)
        for key in ("private-contract", "do-not-print"):
            self.assertNotIn(key, stdout.getvalue()+stderr.getvalue())
