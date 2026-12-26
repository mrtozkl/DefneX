"""Synthetic telemetry and internal webhook for check-observability.py."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import time

events = []


class Handler(BaseHTTPRequestHandler):
    full = True

    def reply(self, data, mime="application/json"):
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.end_headers()
        self.wfile.write(data.encode())

    def do_GET(self):
        if self.path == "/events":
            return self.reply(json.dumps(events))
        labels = '{pipeline_id="orders",source="postgres",target="postgres"}'
        values = dict(pipeline_up=1, queue_fill_ratio=1 if self.full else 0, checkpoint_age_seconds=10,
                      last_write_timestamp_seconds=time.time(), checkpoint_timestamp_seconds=time.time() - 10,
                      last_batch_duration_seconds=0.2, write_in_progress_seconds=0, batch_errors_total=0,
                      dlq_records_total=0, events_applied_total=int(time.time()),
                      applied_bytes_total=int(time.time()) * 100, replication_lag_seconds=1, retries_total=2)
        lines = []
        for key, value in values.items():
            kind = "counter" if key.endswith("_total") else "gauge"
            lines.extend([f"# TYPE defnex_{key} {kind}", f"defnex_{key}{labels} {value}"])
        self.reply("\n".join(lines) + "\n", "text/plain; version=0.0.4")

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/drain":
            Handler.full = False
        elif self.path == "/hooks":
            events.append(data)
        else:
            return self.send_error(404)
        self.reply("{}")


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
