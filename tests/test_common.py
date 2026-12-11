import io
import os
import tempfile
import importlib.util
import unittest
from contextlib import redirect_stdout, redirect_stderr
from pathlib import Path
from unittest.mock import patch

from common.locking import exclusive_lock
from common.pandaai import PandaAIClient, PandaAIConfigurationError
from common.sdk_session import SESSIONS


class CommonTests(unittest.TestCase):
    def setUp(self):
        SESSIONS.clear()

    def test_login_once_redacts_token_and_account_switch(self):
        class SDK:
            calls = 0

            @classmethod
            def init_token(cls, **kwargs):
                cls.calls += 1
                print(kwargs)
                return "unit-secret-token"

            @classmethod
            def get_trade_cal(cls, **kwargs):
                raise RuntimeError("unit-secret-token username-one password-one")

        env = {"PANDA_DATA_USERNAME": "username-one", "PANDA_DATA_PASSWORD": "password-one"}
        capture = io.StringIO()
        with patch.dict(os.environ, env, clear=True), patch("common.pandaai.importlib.import_module", return_value=SDK):
            with redirect_stdout(capture), redirect_stderr(capture):
                one = PandaAIClient.from_env(simulate_if_missing=False)
                two = PandaAIClient.from_env(simulate_if_missing=False)
                with self.assertRaises(RuntimeError) as exc:
                    two.get_trade_cal()
            self.assertEqual(SDK.calls, 1)
            self.assertEqual(capture.getvalue(), "")
            for secret in ["unit-secret-token", "username-one", "password-one"]:
                self.assertNotIn(secret, str(exc.exception) + repr(one) + str(one.public_dict()))
            first_key = one.cache_identity()
            os.environ["PANDA_DATA_USERNAME"] = "username-two"
            three = PandaAIClient.from_env(simulate_if_missing=False)
            self.assertNotEqual(first_key, three.cache_identity())
            with self.assertRaisesRegex(RuntimeError, "account changed"):
                one.get_trade_cal()

    def test_data_node_identity_tracks_configuration(self):
        client = PandaAIClient()
        a = client.data_node("get_stock_daily", kwargs={"symbol": "000001.SZ"})
        b = client.data_node("get_stock_daily", kwargs={"symbol": "600519.SH"})
        self.assertNotEqual(a.__cache_identity__(), b.__cache_identity__())
        config = {"exchange": "SH"}

        def request(inputs, context):
            return config

        dynamic = client.data_node("get_trade_cal", request_builder=request)
        before = dynamic.__cache_identity__()
        config["exchange"] = "SZ"
        self.assertNotEqual(before, dynamic.__cache_identity__())

    def test_bad_timeout_and_missing_credentials_fail_closed(self):
        for value in ("nan", "inf", "0", "-1", "not-a-number"):
            with patch.dict(os.environ, {"PANDA_DATA_TIMEOUT_SECONDS": value}, clear=True):
                with self.assertRaises(PandaAIConfigurationError):
                    PandaAIClient.from_env()
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(PandaAIConfigurationError):
                PandaAIClient.from_env(simulate_if_missing=False)

    def test_smoke_bounds_before_authentication(self):
        from research_dag_cache.scripts.smoke_pandaai import _request
        for symbol in ("", "*", "000001.SZ,600519.SH"):
            with self.assertRaises(ValueError):
                _request("get_stock_daily", "20260105", "20260106", "SH", symbol)
        with self.assertRaises(ValueError):
            _request("get_stock_daily", "20260105", "20260206", "SH", "000001.SZ")

    def test_lock_excludes_and_releases(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "store.lock"
            with exclusive_lock(path):
                with self.assertRaisesRegex(RuntimeError, "busy"):
                    with exclusive_lock(path):
                        pass
            with exclusive_lock(path):
                self.assertTrue(path.exists())

    @unittest.skipUnless(importlib.util.find_spec("panda_data"), "optional pinned SDK not installed")
    def test_installed_sdk_auth_does_not_touch_disk(self):
        import panda_data
        import panda_data.auth_manager as auth
        from panda_data.transport.http import HTTPClient, HTTPClientConfig
        from common.sdk_session import memory_auth, SESSION_LOCK
        sentinel = RuntimeError("disk credential hook must not run")
        with patch.object(auth, "_persist_credentials", side_effect=sentinel) as write:
            with SESSION_LOCK, memory_auth(panda_data, "unit-user", "unit-password", "https://example.invalid", 3):
                auth.save_auth_state("unit-user", "unit-password", "https://example.invalid", "unit-token")
                self.assertEqual(auth.get_password(), "unit-password")
                client = HTTPClient(HTTPClientConfig(base_url="https://example.invalid"))
                self.assertEqual(client._config.timeout, 3)
            self.assertIs(auth._persist_credentials, write)
            write.assert_not_called()
            # The retained exit callback must not delete another application's user.json.
            with patch.object(client, "_get_token_file_path", side_effect=sentinel):
                client.close()


if __name__ == "__main__":
    unittest.main()
