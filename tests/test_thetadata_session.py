import json
import threading
import time

import grpc
import pytest

from thetadata_etl.session import (
    SESSION_KEY,
    RetryingThetaClient,
    ThetaSession,
    clear_shared_session,
    is_invalid_session,
    load_session,
    refresh_session,
)


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.gets = 0
        self.sets = 0
        self._data = threading.Lock()
        self._lock = threading.Lock()

    def get(self, key: str) -> str | None:
        with self._data:
            self.gets += 1
            return self.values.get(key)

    def set(self, key: str, value: str) -> bool:
        with self._data:
            self.sets += 1
            self.values[key] = value
            return True

    def delete(self, key: str) -> int:
        with self._data:
            self.values.pop(key, None)
            return 1

    def lock(self, name: str, timeout: float | None = None, **_kwargs: object):
        del name, timeout
        return self._lock


class _Status:
    def __init__(self, name: str) -> None:
        self.name = name


class _Rpc(grpc.RpcError):
    def __init__(self, name: str) -> None:
        super().__init__()
        self._name = name

    def code(self) -> _Status:
        return _Status(self._name)


def _session(session_id: str) -> ThetaSession:
    return ThetaSession(session_id, "user@example.com", 0, 1, 0)


def _login_once(session: ThetaSession):
    calls: list[str] = []

    def login(api_key: str) -> tuple[ThetaSession, None]:
        calls.append(api_key)
        time.sleep(0.05)
        return session, None

    return calls, login


@pytest.fixture(autouse=True)
def _reset_session_cache() -> None:
    clear_shared_session()


def test_one_login_is_shared_by_later_callers() -> None:
    redis = FakeRedis()
    calls, login = _login_once(_session("s1"))
    first = load_session(redis, "key", login)
    redis.gets = 0
    started = time.perf_counter()
    again = [load_session(redis, "key", login) for _ in range(1000)]
    elapsed = time.perf_counter() - started
    assert calls == ["key"]
    assert first == again[0]
    assert {item.session_id for item in again} == {"s1"}
    assert redis.gets == 0
    assert redis.sets == 1
    assert elapsed < 0.25
    assert json.loads(redis.values[SESSION_KEY])["session_id"] == "s1"


def test_concurrent_callers_login_once() -> None:
    redis = FakeRedis()
    calls, login = _login_once(_session("s1"))
    found: list[str] = []
    errors: list[BaseException] = []

    def load() -> None:
        try:
            found.append(load_session(redis, "key", login).session_id)
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=load) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert calls == ["key"]
    assert found == ["s1"] * 8


def test_a_second_process_reuses_the_stored_session() -> None:
    redis = FakeRedis()
    calls, login = _login_once(_session("s1"))
    load_session(redis, "key", login)
    clear_shared_session()
    adopted = load_session(redis, "key", login)
    assert adopted.session_id == "s1"
    assert calls == ["key"]
    assert redis.sets == 1


def test_refresh_replaces_only_the_failed_session() -> None:
    redis = FakeRedis()
    calls, login = _login_once(_session("s1"))
    load_session(redis, "key", login)
    replacement = _session("s2")

    def relogin(api_key: str) -> tuple[ThetaSession, None]:
        calls.append(api_key)
        return replacement, None

    refreshed = refresh_session(redis, "key", "s1", relogin)
    adopted = refresh_session(redis, "key", "s1", relogin)
    assert refreshed.session_id == "s2"
    assert adopted.session_id == "s2"
    assert calls == ["key", "key"]
    assert json.loads(redis.values[SESSION_KEY])["session_id"] == "s2"


def test_refresh_adopts_a_session_another_process_stored() -> None:
    redis = FakeRedis()
    calls, login = _login_once(_session("s1"))
    load_session(redis, "key", login)
    redis.values[SESSION_KEY] = _session("s2").to_json()

    def relogin(api_key: str) -> tuple[ThetaSession, None]:
        calls.append("again")
        return _session("s3"), None

    adopted = refresh_session(redis, "key", "s1", relogin)
    assert adopted.session_id == "s2"
    assert calls == ["key"]


def test_concurrent_refresh_logs_in_once() -> None:
    redis = FakeRedis()
    load_session(redis, "key", _login_once(_session("s1"))[1])
    calls: list[str] = []

    def relogin(api_key: str) -> tuple[ThetaSession, None]:
        calls.append(api_key)
        time.sleep(0.05)
        return _session("s2"), None

    found: list[str] = []

    def refresh() -> None:
        found.append(refresh_session(redis, "key", "s1", relogin).session_id)

    threads = [threading.Thread(target=refresh) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert calls == ["key"]
    assert found == ["s2"] * 8


def test_a_dead_session_is_retried_once_on_the_new_client() -> None:
    class _Dead:
        def fetch(self) -> str:
            raise _Rpc("UNAUTHENTICATED")

    class _Live:
        def __init__(self) -> None:
            self.calls = 0

        def fetch(self) -> str:
            self.calls += 1
            return "ok"

    live = _Live()
    refreshes: list[str] = []

    def refresh(failed: str) -> tuple[object, str]:
        refreshes.append(failed)
        return live, "s2"

    client = RetryingThetaClient(_Dead(), "s1", refresh)
    assert client.fetch() == "ok"
    assert refreshes == ["s1"]
    assert live.calls == 1
    assert client.fetch() == "ok"
    assert live.calls == 2
    assert refreshes == ["s1"]


def test_concurrent_dead_sessions_refresh_once() -> None:
    started = threading.Barrier(2)

    class _Dead:
        def fetch(self) -> str:
            started.wait(timeout=2)
            raise _Rpc("UNAUTHENTICATED")

    class _Live:
        def fetch(self) -> str:
            return "ok"

    refreshes: list[str] = []
    gate = threading.Lock()

    def refresh(failed: str) -> tuple[object, str]:
        with gate:
            refreshes.append(failed)
            time.sleep(0.05)
        return _Live(), "s2"

    client = RetryingThetaClient(_Dead(), "s1", refresh)
    found: list[str] = []

    def call() -> None:
        found.append(client.fetch())

    threads = [threading.Thread(target=call) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert found == ["ok", "ok"]
    assert refreshes == ["s1"]


def test_a_second_invalid_session_is_not_swallowed() -> None:
    class _Dead:
        def fetch(self) -> str:
            raise _Rpc("UNAUTHENTICATED")

    refreshes: list[str] = []

    def refresh(failed: str) -> tuple[object, str]:
        refreshes.append(failed)
        return _Dead(), "s2"

    client = RetryingThetaClient(_Dead(), "s1", refresh)
    with pytest.raises(grpc.RpcError):
        client.fetch()
    assert refreshes == ["s1"]


def test_other_rpc_errors_are_not_treated_as_a_dead_session() -> None:
    assert is_invalid_session(_Rpc("UNAUTHENTICATED")) is True
    assert is_invalid_session(_Rpc("UNAVAILABLE")) is False
    assert is_invalid_session(RuntimeError("Invalid session ID")) is True
    assert is_invalid_session(RuntimeError("no chain")) is False


def test_success_path_does_not_serialize_callers() -> None:
    class _Slow:
        def fetch(self) -> str:
            time.sleep(0.1)
            return "ok"

    client = RetryingThetaClient(_Slow(), "s1", lambda _failed: (_Slow(), "s2"))
    started = time.perf_counter()
    threads = [threading.Thread(target=client.fetch) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - started
    assert elapsed < 0.25
