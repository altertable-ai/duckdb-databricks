#!/usr/bin/env python3
"""Stand-in for the Databricks SQL Statement Execution API.

`SELECT statement FROM recorded` lists every statement received, and `SELECT * FROM stats` counts other requests.
A marker in a comment of the statement changes how the server behaves:

  __pending__   the result is ready on the second poll
  __slow__      the result is never ready
  __429__       the first submit is rejected with 429. __503__ and __401__ do the same with their status.
  __drop__      the first submit runs, but its connection closes without a response
  __expired__   the first link to each chunk is past its expiration and does not work
  __403__       the first link to each chunk is rejected
  __moved__     the submit is redirected to a service that is not Databricks

These markers change the link to the first chunk:

  __file__      it names a local file
  __http__      it uses http, also when the server uses https
  __redirect__  it redirects to a link that works
  __text__      it returns text instead of an Arrow stream
  __header__    it asks for a header whose value contains another header

Usage: server.py [certificate and key file]. Prints the http port and, with a certificate, the https port of a second
server with its own data.
"""

import itertools
import json
import re
import ssl
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pyarrow as pa
import pyarrow.ipc as ipc

from warehouse import Warehouse

# Small enough that most results have several chunks
CHUNK_ROWS = 2
LINK_HEADER = ("X-Databricks-Test", "1")
LINK_MARKERS = {
    "__expired__": "expired",
    "__403__": "forbidden",
    "__file__": "file",
    "__http__": "http",
    "__redirect__": "redirect",
    "__text__": "text",
    "__header__": "header",
}
ARROW_TYPES = {"INT": pa.int32(), "BIGINT": pa.int64(), "DOUBLE": pa.float64(), "STRING": pa.string()}


def arrow_type(type_text):
    decimal = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", type_text)
    if decimal:
        return pa.decimal128(int(decimal[1]), int(decimal[2]))
    return pa.string() if type_text == "VARIANT" else ARROW_TYPES[type_text]


def arrow_stream(columns, rows):
    schema = pa.schema([(name, arrow_type(type_text)) for name, type_text in columns])
    arrays = [pa.array([row[i] for row in rows], type=field.type) for i, field in enumerate(schema)]
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, schema) as writer:
        writer.write_batch(pa.record_batch(arrays, schema=schema))
    return sink.getvalue().to_pybytes()


class Statement:
    def __init__(self, statement_id, body):
        self.id = statement_id
        self.sql = body["statement"]
        self.arrow = body["format"] == "ARROW_STREAM"
        self.polls_left = {"__pending__": 1, "__slow__": float("inf")}.get(self.marker("pending", "slow"), 0)
        self.state = "SUCCEEDED"
        self.error = None
        self.columns = []
        self.chunks = []

    def marker(self, *names):
        return next((f"__{name}__" for name in names if f"__{name}__" in self.sql), None)

    def run(self, warehouse, body):
        parameters = {item["name"]: item["value"] for item in body.get("parameters", [])}
        try:
            self.columns, rows = warehouse.execute(self.sql, body["schema"], parameters)
            self.chunks = [rows[i : i + CHUNK_ROWS] for i in range(0, len(rows), CHUNK_ROWS)]
        except Exception as error:
            self.state = "FAILED"
            self.error = {"error_code": "TEST_ERROR", "message": str(error)}

    def result(self, server, index, link="fresh"):
        if not self.arrow:
            rows = [[None if cell is None else str(cell) for cell in row] for row in self.chunks[index]]
            return {"chunk_index": index, "data_array": rows}
        scheme = "http" if link == "http" else server.scheme
        url = f"{scheme}://127.0.0.1:{server.server_port}/chunk/{self.id}/{index}/{link}"
        name, value = LINK_HEADER
        return {
            "external_links": [
                {
                    "chunk_index": index,
                    "external_link": "file:///etc/hosts" if link == "file" else url,
                    "expiration": "2000-01-01T00:00:00.000Z" if link == "expired" else "2099-01-01T00:00:00.000Z",
                    "http_headers": {name: f"{value}\r\nX-Injected: 1" if link == "header" else value},
                }
            ]
        }

    def response(self, server):
        if self.state == "SUCCEEDED" and self.polls_left > 0:
            return {"statement_id": self.id, "status": {"state": "PENDING"}}
        if self.state != "SUCCEEDED":
            return {"statement_id": self.id, "status": {"state": self.state, "error": self.error}}
        columns = [{"name": name, "type_text": type_text} for name, type_text in self.columns]
        link = next((link for marker, link in LINK_MARKERS.items() if marker in self.sql), "fresh")
        return {
            "statement_id": self.id,
            "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": columns}, "total_chunk_count": len(self.chunks)},
            "result": self.result(server, 0, link) if self.chunks else {},
        }


class Server(ThreadingHTTPServer):
    def __init__(self, certificate=None):
        super().__init__(("127.0.0.1", 0), Handler)
        self.scheme = "https" if certificate else "http"
        if certificate:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(certificate)
            self.socket = context.wrap_socket(self.socket, server_side=True)
        self.lock = threading.Lock()
        self.warehouse = Warehouse()
        self.statements = {}
        self.statement_ids = map(str, itertools.count(1))
        self.seen = set()

    def count(self, name):
        self.warehouse.db.execute(f"UPDATE stats SET {name} = {name} + 1")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def send(self, status, payload, headers=()):
        data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def send_error_code(self, status, error_code):
        self.send(status, {"error_code": error_code, "message": f"fake {error_code}"}, [("Retry-After", "0")])

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.lock:
            if self.path == "/oidc/v1/token":
                self.server.count("token_requests")
                self.send(200, {"access_token": "oauth", "expires_in": 3600})
            elif not self.headers.get("Authorization", "").startswith("Bearer "):
                self.send_error_code(401, "UNAUTHORIZED")
            elif self.path == "/not-databricks":
                self.send_error_code(400, "NOT_DATABRICKS")
            elif self.path == "/api/2.0/sql/statements":
                self.submit(json.loads(body))
            else:
                statement_id = re.fullmatch(r"/api/2.0/sql/statements/(\d+)/cancel", self.path)[1]
                self.server.count("cancels")
                self.server.statements[statement_id].state = "CANCELED"
                self.send(200, {})

    def submit(self, body):
        statement = Statement(next(self.server.statement_ids), body)
        self.server.warehouse.db.execute("INSERT INTO recorded VALUES (?)", (statement.sql,))
        if statement.marker("moved"):
            self.send(307, {}, [("Location", "/not-databricks")])
            return
        first = statement.sql not in self.server.seen
        self.server.seen.add(statement.sql)
        rejected = statement.marker("429", "503", "401")
        if first and rejected:
            self.send_error_code(int(rejected.strip("_")), "REJECTED")
            return
        statement.run(self.server.warehouse, body)
        self.server.statements[statement.id] = statement
        if first and statement.marker("drop"):
            self.close_connection = True
            return
        self.send(200, statement.response(self.server))

    def do_GET(self):
        with self.server.lock:
            link = re.fullmatch(r"/chunk/(\d+)/(\d+)/(\w+)", self.path)
            if link:
                self.send_chunk(self.server.statements[link[1]], int(link[2]), link[3])
                return
            if not self.headers.get("Authorization", "").startswith("Bearer "):
                self.send_error_code(401, "UNAUTHORIZED")
                return
            path = re.fullmatch(r"/api/2.0/sql/statements/(\d+)(?:/result/chunks/(\d+))?", self.path)
            statement = self.server.statements[path[1]]
            if path[2]:
                self.send(200, statement.result(self.server, int(path[2])))
                return
            self.send(200, statement.response(self.server))
            statement.polls_left -= 1

    def send_chunk(self, statement, index, link):
        if link == "forbidden":
            self.send_error_code(403, "FORBIDDEN")
        elif link == "expired" or self.headers.get(LINK_HEADER[0]) != LINK_HEADER[1]:
            self.send_error_code(400, "BAD_LINK")
        elif self.headers.get("Authorization"):
            # The real storage service rejects these, and the token must not leave the workspace
            self.send_error_code(400, "TOKEN_SENT_TO_STORAGE")
        elif link == "redirect":
            self.send(302, {}, [("Location", f"/chunk/{statement.id}/{index}/fresh")])
        elif link == "text":
            self.send(200, b"root:x:0:0:root:/root:/bin/bash")
        else:
            self.send(200, arrow_stream(statement.columns, statement.chunks[index]))


if __name__ == "__main__":
    servers = [Server()] + [Server(certificate) for certificate in sys.argv[1:]]
    print(*(server.server_port for server in servers), flush=True)
    for server in servers[1:]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    servers[0].serve_forever()
