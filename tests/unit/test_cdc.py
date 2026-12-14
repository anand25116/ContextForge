import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, ClassVar

import pytest

from contextforge.cdc.connector import (
    CONNECTOR_NAME,
    PUBLICATION,
    ConnectClient,
    ConnectError,
    connector_config,
    connector_state,
    topic_for,
    wait_until_running,
)
from contextforge.cli import build_parser


def make_config() -> dict[str, str]:
    return connector_config(
        host="postgres", port=5432, dbname="contextforge", user="debezium", password="pw"
    )


def test_connector_uses_existing_publication_and_slot() -> None:
    config = make_config()
    assert config["plugin.name"] == "pgoutput"
    assert config["publication.name"] == PUBLICATION
    assert config["publication.autocreate.mode"] == "disabled"
    assert config["slot.name"] == "contextforge_cdc"
    assert config["schema.include.list"] == "shop"
    assert config["database.hostname"] == "postgres"
    assert config["database.password"] == "pw"


def test_connector_settings_that_bronze_depends_on() -> None:
    config = make_config()
    assert config["snapshot.mode"] == "initial"
    assert config["decimal.handling.mode"] == "string"
    assert config["skipped.operations"] == "none"
    assert config["value.converter.schemas.enable"] == "false"
    assert all(isinstance(v, str) for v in config.values())


def test_topic_names() -> None:
    assert topic_for("orders") == "contextforge.shop.orders"


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        ({"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}, "RUNNING"),
        ({"connector": {"state": "RUNNING"}, "tasks": []}, "STARTING"),
        ({"connector": {"state": "RUNNING"}, "tasks": [{"state": "FAILED"}]}, "FAILED"),
        ({"connector": {"state": "UNASSIGNED"}, "tasks": [{"state": "RUNNING"}]}, "STARTING"),
    ],
)
def test_connector_state(status: dict[str, Any], expected: str) -> None:
    assert connector_state(status) == expected


class FakeConnect(BaseHTTPRequestHandler):
    configs: ClassVar[dict[str, Any]] = {}
    requests: ClassVar[list[tuple[str, str]]] = []

    def _send(self, code: int, body: object) -> None:
        payload = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        self.requests.append(("GET", self.path))
        if self.path == "/":
            self._send(200, {"version": "test"})
        elif self.path == f"/connectors/{CONNECTOR_NAME}/status" and self.configs:
            self._send(200, {"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]})
        else:
            self._send(404, {"message": "not found"})

    def do_PUT(self) -> None:
        self.requests.append(("PUT", self.path))
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if "connector.class" not in body:
            self._send(400, {"message": "connector.class is required"})
            return
        self.configs[self.path] = body
        self._send(201, {"name": CONNECTOR_NAME, "config": body})

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def connect_url() -> Iterator[str]:
    FakeConnect.configs.clear()
    FakeConnect.requests.clear()
    server = HTTPServer(("127.0.0.1", 0), FakeConnect)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def test_client_registers_connector_idempotently(connect_url: str) -> None:
    client = ConnectClient(connect_url)
    assert client.ping()
    assert client.status(CONNECTOR_NAME) is None
    client.put_config(CONNECTOR_NAME, make_config())
    client.put_config(CONNECTOR_NAME, make_config())
    assert list(FakeConnect.configs) == [f"/connectors/{CONNECTOR_NAME}/config"]
    status = wait_until_running(client, CONNECTOR_NAME, timeout=5)
    assert connector_state(status) == "RUNNING"


def test_client_reports_rejected_config(connect_url: str) -> None:
    with pytest.raises(ConnectError, match=r"connector\.class is required"):
        ConnectClient(connect_url).put_config(CONNECTOR_NAME, {})


def test_client_rejects_non_http_urls() -> None:
    with pytest.raises(ConnectError):
        ConnectClient("file:///etc/passwd")


def test_ping_is_false_when_connect_is_down() -> None:
    assert ConnectClient("http://127.0.0.1:9", timeout=0.5).ping() is False


class ScriptedClient(ConnectClient):
    def __init__(self, statuses: list[dict[str, Any] | None]) -> None:
        super().__init__("http://unused")
        self.statuses = statuses

    def status(self, name: str) -> dict[str, Any] | None:
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]


def test_wait_until_running_polls_through_startup() -> None:
    client = ScriptedClient(
        [
            None,
            {"connector": {"state": "RUNNING"}, "tasks": []},
            {"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]},
        ]
    )
    sleeps: list[float] = []
    wait_until_running(client, CONNECTOR_NAME, timeout=60, sleep=sleeps.append)
    assert len(sleeps) == 2


def test_wait_until_running_surfaces_task_failure() -> None:
    failed = {"connector": {"state": "RUNNING"}, "tasks": [{"state": "FAILED", "trace": "boom"}]}
    with pytest.raises(ConnectError, match="boom"):
        wait_until_running(ScriptedClient([failed]), CONNECTOR_NAME, timeout=60)


def test_wait_until_running_times_out() -> None:
    clock = iter(range(0, 1000, 10))
    with pytest.raises(ConnectError, match="timed out"):
        wait_until_running(
            ScriptedClient([None]),
            CONNECTOR_NAME,
            timeout=30,
            sleep=lambda _: None,
            monotonic=lambda: float(next(clock)),
        )


def test_cdc_cli_arguments() -> None:
    args = build_parser().parse_args(
        ["register-cdc", "--connect-url", "http://connect:8083", "--timeout", "5"]
    )
    assert args.connect_url == "http://connect:8083"
    assert args.timeout == 5.0
