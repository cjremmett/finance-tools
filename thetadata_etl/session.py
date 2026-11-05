from __future__ import annotations

import json
import logging
import os
import threading
from collections.abc import Callable
from dataclasses import dataclass

SESSION_KEY = "thetadata:session"
LOCK_KEY = "thetadata:session_lock"
_LOCK_SECONDS = 30

# Process-local copy of the Redis session. A hit does not touch Redis.
# Login and refresh take the lock, so two activities cannot both call auth_user.
_cache_lock = threading.Lock()
_cached_session: ThetaSession | None = None
_redis_clients: dict[str, object] = {}
_redis_clients_lock = threading.Lock()

Login = Callable[[str], tuple["ThetaSession", object]]


@dataclass(frozen=True)
class ThetaSession:
    session_id: str
    email: str
    stock_subscription: object
    options_subscription: object
    index_subscription: object

    def to_json(self) -> str:
        return json.dumps(
            {
                "session_id": self.session_id,
                "email": self.email,
                "stock_subscription": self.stock_subscription,
                "options_subscription": self.options_subscription,
                "index_subscription": self.index_subscription,
            },
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, raw: str) -> ThetaSession:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise RuntimeError("cached ThetaData session is not JSON") from error
        if not isinstance(payload, dict):
            raise RuntimeError("cached ThetaData session is not an object")
        session_id = payload.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            raise RuntimeError("cached ThetaData session has no session id")
        email = payload.get("email") or ""
        if not isinstance(email, str):
            raise RuntimeError("cached ThetaData session email is not text")
        return cls(
            session_id=session_id,
            email=email,
            stock_subscription=payload.get("stock_subscription"),
            options_subscription=payload.get("options_subscription"),
            index_subscription=payload.get("index_subscription"),
        )


class _AuthView:
    """Stand-in for ThetaClient(existing_authorized_client=...)."""

    def __init__(self, session: ThetaSession) -> None:
        from thetadata._proto.endpoints_pb2 import AuthToken

        self.auth_token = AuthToken(session_uuid=session.session_id)
        self.email = session.email
        self.api_key = None
        self.stock_subscription = session.stock_subscription
        self.options_subscription = session.options_subscription
        self.index_subscription = session.index_subscription
        self.mdds_type = os.getenv("THETADATA_MDDS_TYPE", "PROD")


class RetryingThetaClient:
    """Forwards calls to a ThetaClient and retries once after a dead session.

    The success path takes no lock and does not read Redis. Concurrent calls
    keep running in parallel. A refresh replaces the inner client under the lock.
    """

    def __init__(
        self,
        client: object,
        session_id: str,
        refresh: Callable[[str], tuple[object, str]],
    ) -> None:
        self._client = client
        self._session_id = session_id
        self._refresh = refresh
        self._lock = threading.Lock()

    def __getattr__(self, name: str) -> object:
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        def call(*args: object, **kwargs: object) -> object:
            try:
                return getattr(self._client, name)(*args, **kwargs)
            except Exception as error:
                if not is_invalid_session(error):
                    raise
                self._replace(self._session_id)
                return getattr(self._client, name)(*args, **kwargs)

        return call

    def _replace(self, failed_session_id: str) -> None:
        with self._lock:
            if self._session_id != failed_session_id:
                return
            client, session_id = self._refresh(failed_session_id)
            self._client = client
            self._session_id = session_id


def clear_shared_session() -> None:
    global _cached_session
    with _cache_lock:
        _cached_session = None


def is_invalid_session(error: BaseException) -> bool:
    import grpc

    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, grpc.RpcError) and _status_name(current) == "UNAUTHENTICATED":
            return True
        if "Invalid session ID" in str(current):
            return True
        cause = current.__cause__
        if not isinstance(cause, BaseException) or cause is current:
            cause = (
                current.__context__
                if isinstance(current.__context__, BaseException)
                else None
            )
        current = cause
    return False


def load_session(redis: object, api_key: str, login: Login) -> ThetaSession:
    session, _client = _acquire(redis, api_key, login)
    return session


def refresh_session(
    redis: object, api_key: str, failed_session_id: str, login: Login
) -> ThetaSession:
    session, _client = _refresh(redis, api_key, failed_session_id, login)
    return session


def shared_theta_client(api_key: str, redis_url: str) -> RetryingThetaClient:
    logging.getLogger("thetadata").setLevel(logging.ERROR)
    redis = _redis(redis_url)
    session, client = _acquire(redis, api_key, _login_with_client)
    if client is None:
        client = _open_from_session(session)

    def refresh(failed_session_id: str) -> tuple[object, str]:
        refreshed, refreshed_client = _refresh(
            redis, api_key, failed_session_id, _login_with_client
        )
        if refreshed_client is None:
            refreshed_client = _open_from_session(refreshed)
        return refreshed_client, refreshed.session_id

    return RetryingThetaClient(client, session.session_id, refresh)


def _status_name(error: BaseException) -> str:
    code = getattr(error, "code", None)
    if not callable(code):
        return ""
    status = code()
    name = getattr(status, "name", "")
    return name if isinstance(name, str) else ""


def _remember(session: ThetaSession) -> None:
    global _cached_session
    _cached_session = session


def _read_session(redis: object) -> ThetaSession | None:
    raw = redis.get(SESSION_KEY)
    if not raw:
        return None
    try:
        return ThetaSession.from_json(raw)
    except RuntimeError:
        redis.delete(SESSION_KEY)
        return None


def _write_session(redis: object, session: ThetaSession) -> None:
    redis.set(SESSION_KEY, session.to_json())


def _redis_lock(redis: object):
    return redis.lock(
        LOCK_KEY,
        timeout=_LOCK_SECONDS,
        blocking_timeout=_LOCK_SECONDS,
        raise_on_release_error=False,
    )


def _acquire(
    redis: object, api_key: str, login: Login
) -> tuple[ThetaSession, object | None]:
    cached = _cached_session
    if cached is not None:
        return cached, None
    with _cache_lock:
        if _cached_session is not None:
            return _cached_session, None
        existing = _read_session(redis)
        if existing is not None:
            _remember(existing)
            return existing, None
        with _redis_lock(redis):
            existing = _read_session(redis)
            if existing is not None:
                _remember(existing)
                return existing, None
            session, client = login(api_key)
            _write_session(redis, session)
            _remember(session)
            return session, client


def _refresh(
    redis: object, api_key: str, failed_session_id: str, login: Login
) -> tuple[ThetaSession, object | None]:
    with _cache_lock:
        cached = _cached_session
        if cached is not None and cached.session_id != failed_session_id:
            return cached, None
        with _redis_lock(redis):
            current = _read_session(redis)
            if current is not None and current.session_id != failed_session_id:
                _remember(current)
                return current, None
            session, client = login(api_key)
            _write_session(redis, session)
            _remember(session)
            return session, client


def _login_with_client(api_key: str) -> tuple[ThetaSession, object]:
    logging.getLogger("thetadata").setLevel(logging.ERROR)
    from thetadata import ThetaClient

    client = ThetaClient(api_key=api_key, dataframe_type="polars")
    token = client.auth_token
    session_id = getattr(token, "session_uuid", "")
    if not isinstance(session_id, str) or not session_id:
        raise RuntimeError("ThetaData login returned no session id")
    session = ThetaSession(
        session_id=session_id,
        email=str(getattr(client, "email", "") or ""),
        stock_subscription=getattr(client, "stock_subscription", None),
        options_subscription=getattr(client, "options_subscription", None),
        index_subscription=getattr(client, "index_subscription", None),
    )
    return session, client


def _open_from_session(session: ThetaSession) -> object:
    logging.getLogger("thetadata").setLevel(logging.ERROR)
    from thetadata import ThetaClient

    return ThetaClient(
        existing_authorized_client=_AuthView(session),
        dataframe_type="polars",
    )


def _redis(url: str) -> object:
    import redis

    with _redis_clients_lock:
        client = _redis_clients.get(url)
        if client is None:
            client = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
            )
            _redis_clients[url] = client
        return client
