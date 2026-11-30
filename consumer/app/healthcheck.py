"""Healthcheck del contenedor: GET /healthz del propio consumidor.

Solo usa socket (sin urllib ni el paquete app) para arrancar rápido y con poca
memoria: se ejecuta con `python -I -S` cada 10 s dentro del límite de 80 MiB.
Sale con 0 si la respuesta es 200.
"""
import os
import socket
import sys

port = int(os.environ.get("LISTEN", "0.0.0.0:8090").rpartition(":")[2])
try:
    with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
        s.sendall(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n")
        status = s.recv(64).split(b" ", 2)[1]
except (OSError, IndexError):
    sys.exit(1)
sys.exit(0 if status == b"200" else 1)
