# Plantilla de nginx.conf. El comando del servicio `web` sustituye __NS__ por
# el DNS de /etc/resolv.conf (aardvark-dns en podman) y escribe /etc/nginx/nginx.conf.
# `proxy_pass $up` con `resolver ... valid=2s` vuelve a resolver los nombres, así
# que el proxy sigue funcionando si el consumidor se detiene y vuelve con otra IP.
worker_processes 1;
error_log /dev/stderr warn;
pid /tmp/nginx.pid;

events {
    worker_connections 256;
}

http {
    include /etc/nginx/mime.types;
    default_type application/octet-stream;
    access_log off;
    sendfile on;
    keepalive_timeout 30s;
    server_tokens off;

    resolver __NS__ valid=2s ipv6=off;
    resolver_timeout 2s;

    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $host;
    proxy_connect_timeout 2s;
    proxy_read_timeout 15s;
    proxy_buffering off;

    server {
        listen 80;
        root /etc/nginx/poc;
        index index.html;

        # Productor (pruebas, cola y su durable, control de NATS).
        location ~ ^/api/(prueba|cola|nats)(/|$) {
            set $up http://producer:8091;
            proxy_pass $up;
        }

        # Consumidor (estado, consumo, métricas, fallas y rechazados).
        location ~ ^/api/(consumidor|consumo|metricas|fallas|rechazados)$ {
            set $up http://consumer:8090;
            proxy_pass $up;
        }

        # Base de datos (limpiar) y trazabilidad de últimos mensajes.
        location ~ ^/api/(bd|trazabilidad)(/|$) {
            set $up http://consumer:8090;
            proxy_pass $up;
        }

        # Verificación de una prueba en PostgreSQL (consulta más larga).
        location ~ "^/api/verificacion/[0-9a-fA-F-]{36}$" {
            set $up http://consumer:8090;
            proxy_read_timeout 30s;
            proxy_pass $up;
        }

        location /api/ {
            return 404;
        }

        location ~ \.tpl$ {
            return 404;
        }

        location / {
            add_header Cache-Control "no-cache";
            try_files $uri $uri/ =404;
        }
    }
}
