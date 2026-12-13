"""
job_server.py — Serveur HTTP léger sur spark-master (port 8999)
Permet à Airflow de déclencher spark-submit sur le conteneur Spark existant
sans avoir besoin d'installer Java ni PySpark dans le conteneur Airflow.
"""

import json
import os
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer

SPARK_SUBMIT = "/usr/local/spark/bin/spark-submit"
ALLOWED_DIR = "/opt/spark-jobs/"


class SparkJobHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"status": "ok"}).encode("utf-8"))
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        if self.path != "/run":
            self.send_response(404)
            self.end_headers()
            return

        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        script = body.get("script", "")
        master = body.get("master", "local[*]")

        if not script.startswith(ALLOWED_DIR) or not os.path.exists(script):
            self.send_response(400)
            self.end_headers()
            self.wfile.write(json.dumps({"error": f"Invalid script: {script}"}).encode("utf-8"))
            return

        cmd = [
            SPARK_SUBMIT,
            "--master", master,
            "--conf", "spark.jars.ivy=/tmp/.ivy2",
            script,
        ]
        print(f"🚀 Running Spark job: {' '.join(cmd)}", flush=True)
        proc = subprocess.run(cmd, capture_output=True, text=True)

        status_code = 200 if proc.returncode == 0 else 500
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({
            "returncode": proc.returncode,
            "stdout": proc.stdout[-8000:],
            "stderr": proc.stderr[-8000:],
        }).encode("utf-8"))


if __name__ == "__main__":
    port = int(os.getenv("SPARK_JOB_PORT", "8999"))
    print(f"⚡ Spark Job Runner listening on 0.0.0.0:{port}", flush=True)
    HTTPServer(("0.0.0.0", port), SparkJobHandler).serve_forever()
