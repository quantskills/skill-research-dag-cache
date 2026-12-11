"""Scoped compatibility guard for the pinned SDK's disk-backed auth hooks.

Only clients constructed inside this guard are prevented from deleting auth
files at exit. SDK files and existing external credential files are untouched.
Use this boundary from a dedicated process; raw concurrent SDK access bypasses
the wrapper's session lock and is not supported.
"""
from contextlib import contextmanager, ExitStack, redirect_stdout, redirect_stderr
import dataclasses
import importlib
import logging
import os
import threading
from types import ModuleType

SESSION_LOCK = threading.RLock()
SESSIONS = {}


@contextmanager
def quiet_sdk():
    previous = logging.root.manager.disable
    with open(os.devnull, "w") as sink, redirect_stdout(sink), redirect_stderr(sink):
        logging.disable(logging.CRITICAL)
        try:
            yield
        finally:
            logging.disable(previous)


@contextmanager
def memory_auth(sdk, username, password, base_url, timeout):
    # Test doubles have no installed module or disk hooks.
    if not isinstance(sdk, ModuleType) or getattr(sdk, "__name__", "") != "panda_data":
        yield
        return
    auth = importlib.import_module("panda_data.auth_manager")
    transport = importlib.import_module("panda_data.transport.http")
    required = ("_persist_credentials", "_read_persisted_credentials", "get_token")
    if any(not callable(getattr(auth, name, None)) for name in required):
        raise RuntimeError("unsupported SDK auth implementation; refusing disk-backed authentication")
    original_init = transport.HTTPClient.__init__

    def guarded_init(client, config):
        config = dataclasses.replace(config, timeout=timeout, max_retries=0, verify_ssl=True)
        original_init(client, config)
        client._delete_token_file = lambda: None

    def replace(stack, obj, name, value):
        original = getattr(obj, name)
        setattr(obj, name, value)
        stack.callback(setattr, obj, name, original)

    with ExitStack() as stack:
        replace(stack, auth, "_persist_credentials", lambda *a, **k: None)
        replace(stack, auth, "_read_persisted_credentials", lambda: {
            "username": username, "password": password, "base_url": base_url})
        replace(stack, transport.HTTPClient, "__init__", guarded_init)
        yield
