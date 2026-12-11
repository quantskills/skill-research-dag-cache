"""Credential-safe boundary for the optional ``panda_data`` SDK.

The live path reads credentials only from the process environment, initializes
the verified SDK, and delegates ``get_xxx`` calls to its module-level API. If
the credentials or SDK are unavailable, callers can keep using deterministic
simulation without any network request.
"""

from __future__ import annotations

import dataclasses
import functools
import hashlib
import importlib
import math
import os
import sys
import inspect
import marshal
import copy
from importlib.metadata import version as package_version, PackageNotFoundError
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from common.canonical import stable_hash
from common.sdk_session import SESSION_LOCK, SESSIONS, memory_auth, quiet_sdk


class PandaAIConfigurationError(RuntimeError):
    """Raised when the PandaAI SDK boundary cannot be configured safely."""


def _public_url(value: str | None) -> str | None:
    """Return a safe URL representation without query strings or fragments."""
    if not value:
        return None
    from urllib.parse import urlsplit, urlunsplit

    parts = urlsplit(value)
    if not parts.scheme or not parts.netloc:
        return "<configured>"
    try:
        hostname = parts.hostname
        port = parts.port
    except ValueError:
        return "<configured>"
    if not hostname:
        return "<configured>"
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    netloc = hostname if port is None else f"{hostname}:{port}"
    return urlunsplit((parts.scheme, netloc, parts.path.rstrip("/"), "", ""))


def _redact_text(text: str, values: Sequence[str | None]) -> str:
    result = str(text)
    for value in values:
        if value:
            result = result.replace(value, "<redacted>")
    return result


def to_jsonable(value: Any) -> Any:
    """Convert SDK results, including pandas DataFrames, to cache-safe values.

    The adapter is deliberately dependency-free. It detects DataFrame-like
    objects through ``to_dict(orient="records")`` instead of importing pandas,
    so simulation and unit tests do not require the live SDK stack.
    """
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, bytes):
        return {
            "__bytes_sha256__": hashlib.sha256(value).hexdigest(),
            "length": len(value),
        }
    if type(value).__name__ in {"NAType", "NaTType"}:
        return None
    if isinstance(value, Mapping):
        return {str(key): to_jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return [to_jsonable(item) for item in sorted(value, key=repr)]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return to_jsonable(dataclasses.asdict(value))

    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        try:
            return to_jsonable(to_dict(orient="records"))
        except (TypeError, ValueError):
            return to_jsonable(to_dict())

    item = getattr(value, "item", None)
    if callable(item):
        try:
            converted = item()
        except (TypeError, ValueError):
            converted = value
        if converted is not value:
            return to_jsonable(converted)

    to_list = getattr(value, "tolist", None)
    if callable(to_list):
        converted = to_list()
        if converted is not value:
            return to_jsonable(converted)

    raise TypeError(f"value of type {type(value).__name__} is not JSON serializable")


def _validate_get_method(method_name: str) -> None:
    if not isinstance(method_name, str) or not method_name.startswith("get_") or not method_name.isidentifier():
        raise ValueError("method_name must be a valid panda_data get_xxx method")


class PandaAIClient:
    """Lazy, credential-safe wrapper around the ``panda_data`` SDK."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        simulated: bool = True,
        timeout: float = 30.0,
        _sdk: Any = None,
        _simulation_reason: str | None = None,
        _sensitive_values: Sequence[str | None] = (),
    ) -> None:
        self.base_url = base_url
        self.simulated = bool(simulated)
        self.timeout = float(timeout)
        self._sdk = _sdk
        self._simulation_reason = _simulation_reason
        self._sensitive_values = tuple(value for value in _sensitive_values if value)
        self.credential_kind = "password" if self._sensitive_values else None
        self._session_key = None
        self._username = None
        self._password = None
        self._effective_base_url = base_url
        self.request_count = 0

    @classmethod
    def from_env(cls, *, simulate_if_missing: bool = True) -> "PandaAIClient":
        """Build a client from externally injected environment variables.

        The live contract is intentionally small:

        - ``PANDA_DATA_USERNAME``
        - ``PANDA_DATA_PASSWORD``
        - optional ``PANDA_DATA_BASE_URL``

        The environment file or secret manager belongs outside this project.
        This method never opens an env file, writes credentials, or prints them.
        """
        username = os.environ.get("PANDA_DATA_USERNAME")
        password = os.environ.get("PANDA_DATA_PASSWORD")
        base_url = os.environ.get("PANDA_DATA_BASE_URL") or None
        raw_timeout = os.environ.get("PANDA_DATA_TIMEOUT_SECONDS", "30")

        try:
            timeout = float(raw_timeout)
            if not math.isfinite(timeout) or timeout <= 0 or timeout > 300:
                raise ValueError()
        except ValueError as exc:
            raise PandaAIConfigurationError("PANDA_DATA_TIMEOUT_SECONDS must be finite and in (0, 300]") from exc

        has_username = bool(username)
        has_password = bool(password)
        if has_username != has_password:
            raise PandaAIConfigurationError(
                "PANDA_DATA_USERNAME and PANDA_DATA_PASSWORD must be provided together"
            )

        sensitive_values = (username, password, hashlib.md5(password.encode("utf-8")).hexdigest() if password else None)
        if not has_username:
            if simulate_if_missing:
                return cls(
                    base_url=base_url,
                    simulated=True,
                    timeout=timeout,
                    _simulation_reason="credentials_missing",
                )
            raise PandaAIConfigurationError(
                "PANDA_DATA_USERNAME and PANDA_DATA_PASSWORD are required for live mode"
            )

        try:
            with SESSION_LOCK, quiet_sdk():
                sdk = importlib.import_module("panda_data")
        except (ImportError, ModuleNotFoundError):
            if simulate_if_missing:
                return cls(
                    base_url=base_url,
                    simulated=True,
                    timeout=timeout,
                    _simulation_reason="sdk_unavailable",
                    _sensitive_values=sensitive_values,
                )
            raise PandaAIConfigurationError(
                "panda_data SDK is unavailable; install the pinned live requirement or use simulation"
            ) from None

        init_token = getattr(sdk, "init_token", None)
        if not callable(init_token):
            if simulate_if_missing:
                return cls(
                    base_url=base_url,
                    simulated=True,
                    timeout=timeout,
                    _simulation_reason="sdk_missing_init_token",
                    _sensitive_values=sensitive_values,
                )
            raise PandaAIConfigurationError("panda_data.init_token is unavailable")

        init_kwargs: dict[str, Any] = {"username": username, "password": password}
        if base_url:
            init_kwargs["base_url"] = base_url
        effective_url = base_url
        if not effective_url:
            parameter = inspect.signature(init_token).parameters.get("base_url")
            effective_url = parameter.default if parameter and isinstance(parameter.default, str) else None
        session_key = stable_hash([username, password, effective_url, timeout])
        token = None
        try:
            with SESSION_LOCK, quiet_sdk(), memory_auth(sdk, username, password, effective_url, timeout):
                previous = SESSIONS.get(id(sdk))
                if previous and previous[0] == session_key:
                    token = previous[1]
                else:
                    token = init_token(**init_kwargs)
                    if not isinstance(token, str) or not token:
                        raise RuntimeError("SDK login returned no token")
                    SESSIONS[id(sdk)] = (session_key, token, sdk)
        except Exception as exc:
            message = _redact_text(str(exc), sensitive_values)
            raise PandaAIConfigurationError(
                f"panda_data.init_token failed: {message[:500]}"
            ) from None

        client = cls(
            base_url=base_url,
            simulated=False,
            timeout=timeout,
            _sdk=sdk,
            _sensitive_values=(*sensitive_values, token),
        )
        client._session_key = session_key
        client._username, client._password = username, password
        client._effective_base_url = effective_url
        return client

    def cache_identity(self) -> dict[str, Any]:
        """Non-secret namespace separating sources, accounts and simulation."""
        return {
            "mode": "simulated" if self.simulated else "live",
            "source": stable_hash([self._effective_base_url, self._username]),
            "sdk_version": self.public_dict()["sdk_version"],
        }

    @property
    def has_credentials(self) -> bool:
        """Whether SDK initialization completed in live mode."""
        return bool(not self.simulated and self._sdk is not None)

    def __repr__(self) -> str:
        mode = "simulated" if self.simulated else "live"
        sdk_name = "panda_data" if self._sdk is not None else None
        return (
            f"PandaAIClient(mode={mode!r}, sdk={sdk_name!r}, "
            f"base_url={_public_url(self.base_url)!r}, "
            f"credential_kind={self.credential_kind!r}, timeout={self.timeout!r})"
        )

    def public_dict(self) -> dict[str, Any]:
        """Return safe metadata suitable for reports and console output."""
        sdk_version = getattr(self._sdk, "__version__", None)
        if self._sdk is not None and sdk_version is None:
            try:
                sdk_version = package_version("panda_data")
            except PackageNotFoundError:
                pass
        return {
            "mode": "simulated" if self.simulated else "live",
            "sdk": "panda_data" if self._sdk is not None else None,
            "sdk_version": sdk_version,
            "base_url": _public_url(self.base_url),
            "has_credentials": self.has_credentials,
            "credential_kind": self.credential_kind,
            "timeout": self.timeout,
            "simulation_reason": self._simulation_reason if self.simulated else None,
        }

    def redact_text(self, text: str) -> str:
        """Remove environment-backed sensitive values from an error string."""
        values = self._sensitive_values
        if self._sdk is not None:
            auth = sys.modules.get("panda_data.auth_manager")
            if auth is not None:
                token = auth.get_token()
                values = (*values, token)
        return _redact_text(text, values)

    def call(self, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """Call a module-level ``panda_data.get_xxx`` method.

        Simulation returns an empty deterministic payload and never imports or
        contacts the SDK. Live mode returns the SDK object unchanged; use
        :func:`to_jsonable` or :func:`make_pandaai_data_node` when the result
        must be persisted by the DAG cache.
        """
        _validate_get_method(method_name)
        if self.simulated:
            return {"simulated": True, "method": method_name, "data": []}
        if self._sdk is None:
            raise PandaAIConfigurationError("live PandaAI client has no initialized panda_data SDK")

        target = getattr(self._sdk, method_name, None)
        if not callable(target):
            raise PandaAIConfigurationError(f"panda_data.{method_name} is unavailable")
        try:
            with SESSION_LOCK, quiet_sdk(), memory_auth(
                self._sdk, self._username, self._password, self._effective_base_url, self.timeout
            ):
                session = SESSIONS.get(id(self._sdk))
                if self._session_key is not None and (not session or session[0] != self._session_key):
                    raise PandaAIConfigurationError("SDK account changed; recreate client before querying")
                self.request_count += 1
                return target(*args, **kwargs)
        except Exception as exc:
            message = self.redact_text(str(exc))
            raise RuntimeError(f"panda_data.{method_name} failed: {message[:1000]}") from None

    def __getattr__(self, name: str) -> Any:
        """Expose SDK ``get_xxx`` methods without hard-coding the catalog."""
        if name.startswith("get_"):
            return functools.partial(self.call, name)
        raise AttributeError(name)

    def request_json(self, path: str, payload: Any = None, *, method: str = "GET") -> Any:
        """Preserve the old simulation hook while disabling raw live HTTP."""
        if self.simulated:
            return {"simulated": True, "method": method.upper(), "path": path}
        raise PandaAIConfigurationError(
            "raw HTTP is not supported in live mode; call a panda_data get_xxx method instead"
        )

    def data_node(
        self,
        method_name: str,
        *,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        request_builder: Callable[[Mapping[str, Any], Mapping[str, Any]], Mapping[str, Any]] | None = None,
    ) -> Callable[[Mapping[str, Any], Mapping[str, Any]], dict[str, Any]]:
        """Create a JSON-safe DAG node bound to this client."""
        return make_pandaai_data_node(
            method_name,
            args=args,
            kwargs=kwargs,
            request_builder=request_builder,
            client=self,
        )


def make_pandaai_data_node(
    method_name: str,
    *,
    args: Sequence[Any] = (),
    kwargs: Mapping[str, Any] | None = None,
    request_builder: Callable[[Mapping[str, Any], Mapping[str, Any]], Mapping[str, Any]] | None = None,
    client: PandaAIClient | None = None,
) -> Callable[[Mapping[str, Any], Mapping[str, Any]], dict[str, Any]]:
    """Build a DAG node that calls one SDK method and adapts its result.

    ``request_builder(inputs, context)`` may return per-task keyword
    arguments, for example dates derived from ``context["date"]``. The node
    stores only JSON-safe data, not the client or any credential material.
    """
    _validate_get_method(method_name)
    fixed_args = copy.deepcopy(tuple(args))
    fixed_kwargs = copy.deepcopy(dict(kwargs or {}))
    if request_builder is not None and not callable(request_builder):
        raise TypeError("request_builder must be callable")

    def node(inputs: Mapping[str, Any], context: Mapping[str, Any]) -> dict[str, Any]:
        active_client = client if client is not None else context.get("pandaai")
        if not isinstance(active_client, PandaAIClient):
            raise TypeError("PandaAI data nodes require context['pandaai']")
        call_kwargs = copy.deepcopy(fixed_kwargs)
        if request_builder is not None:
            built_kwargs = request_builder(inputs, context)
            if not isinstance(built_kwargs, Mapping):
                raise TypeError("request_builder must return a mapping of keyword arguments")
            call_kwargs.update(dict(built_kwargs))
        result = active_client.call(method_name, *fixed_args, **call_kwargs)
        return {
            "method": method_name,
            "date": context.get("date"),
            "mode": "simulated" if active_client.simulated else "live",
            "data": to_jsonable(result),
        }

    node.__name__ = f"pandaai_{method_name}"
    node.__qualname__ = node.__name__
    def builder_fingerprint():
        if request_builder is None:
            return None
        code = getattr(request_builder, "__code__", None)
        if code is None:
            raise TypeError("request_builder must be a Python function with inspectable code")
        closure = [cell.cell_contents for cell in (request_builder.__closure__ or ())]
        try:
            return stable_hash({
                "code": marshal.dumps(code).hex(), "closure": closure,
                "defaults": request_builder.__defaults__, "kwdefaults": request_builder.__kwdefaults__})
        except TypeError:
            raise TypeError("request_builder closure must be JSON-safe; put mutable parameters in context") from None
    builder_fingerprint()
    identity = {"method": method_name, "args": to_jsonable(fixed_args),
                "kwargs": to_jsonable(fixed_kwargs)}
    node.__pandaai_data_node__ = True
    node.__cache_identity__ = lambda: {
        **identity, "request_builder": builder_fingerprint(),
        "client": client.cache_identity() if client is not None else None}
    return node


__all__ = [
    "PandaAIClient",
    "PandaAIConfigurationError",
    "make_pandaai_data_node",
    "to_jsonable",
]
