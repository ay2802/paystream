"""A stand-in for Kafka and Schema Registry that needs no Docker. For tests only.

The Kafka part is the mock cluster built into the official client library. It is good
for consumer groups, rebalances and crashes, but it does NOT hide aborted transactions
or save offsets sent in a transaction. Use docker compose for the real thing.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar

from confluent_kafka import Producer


class Registry(BaseHTTPRequestHandler):
    schemas: ClassVar[list[str]] = []
    lock = threading.Lock()

    def reply(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        path = self.path.split("?")[0].strip("/").split("/")
        schema = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["schema"]
        with self.lock:
            if schema not in self.schemas:
                self.schemas.append(schema)
            schema_id = self.schemas.index(schema) + 1
        self.reply(200, {"id": schema_id, "subject": path[1], "version": 1, "schema": schema})

    def do_GET(self):
        path = self.path.split("?")[0].strip("/").split("/")
        if path[:2] == ["schemas", "ids"] and 0 < int(path[2]) <= len(self.schemas):
            self.reply(200, {"schema": self.schemas[int(path[2]) - 1], "schemaType": "AVRO"})
        else:
            self.reply(404, {"error_code": 40403, "message": "Schema not found"})

    def log_message(self, *_):
        pass


class LocalCluster:
    def __enter__(self):
        self._broker = Producer({"test.mock.num.brokers": 3, "log_level": 0})
        brokers = self._broker.list_topics(timeout=10).brokers.values()
        self.bootstrap = ",".join(f"{b.host}:{b.port}" for b in brokers)
        Registry.schemas = []
        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Registry)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self.registry_url = f"http://127.0.0.1:{self._http.server_port}"
        return self

    def create_topics(self, names: list[str]) -> None:
        for name in names:  # the mock creates a topic (4 partitions) when it is first asked about
            self._broker.list_topics(name, timeout=10)

    def __exit__(self, *_):
        self._http.shutdown()
        self._broker = None
