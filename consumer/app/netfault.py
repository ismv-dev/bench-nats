"""Proxy TCP para la falla red_bd: corte de la red entre el consumidor y PostgreSQL.

El consumidor habla con PostgreSQL a través de este proxy (127.0.0.1, puerto
efímero). Mientras el corte está activo, el proxy se comporta como una red que
pierde los paquetes, no como un servidor caído:

- no reenvía datos en ningún sentido ni cierra conexiones (sin RST ni FIN): las
  consultas en curso se cuelgan hasta el timeout del cliente (5 s);
- las conexiones nuevas se aceptan, pero no llegan a PostgreSQL: el cliente
  espera la respuesta hasta su connect_timeout (3 s).

Al volver la red, lo retenido sigue su camino, como haría TCP al retransmitir.
Para entonces el cliente ya descartó esas conexiones: PostgreSQL ve el cierre y
aborta la transacción sin COMMIT.

Solo usa asyncio (sin dependencias).
"""
from __future__ import annotations

import asyncio
import contextlib
import logging

log = logging.getLogger("consumer.netfault")

_CHUNK = 64 * 1024


class TcpProxy:
    def __init__(self, target_host: str, target_port: int, connect_timeout: float = 5.0) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self.connect_timeout = connect_timeout
        self.port: int | None = None
        self.conexiones = 0  # abiertas hacia PostgreSQL desde el arranque
        self._abierto = asyncio.Event()
        self._abierto.set()
        self._server: asyncio.base_events.Server | None = None

    @property
    def cortado(self) -> bool:
        return not self._abierto.is_set()

    def set_cortado(self, cortado: bool) -> None:
        if cortado == self.cortado:
            return
        if cortado:
            log.warning("falla red_bd: red con PostgreSQL cortada (los paquetes se pierden)")
            self._abierto.clear()
        else:
            log.info("falla red_bd: red con PostgreSQL restablecida")
            self._abierto.set()

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> int:
        self._server = await asyncio.start_server(self._handle, host, port)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._server.wait_closed(), 1.0)

    async def _handle(self, creader: asyncio.StreamReader, cwriter: asyncio.StreamWriter) -> None:
        try:
            # Con la red cortada, el intento de conexión "se pierde" en el camino.
            await self._abierto.wait()
            ureader, uwriter = await asyncio.wait_for(
                asyncio.open_connection(self.target_host, self.target_port), self.connect_timeout)
        except Exception as e:  # noqa: BLE001 - PostgreSQL inalcanzable: se cierra
            log.debug("proxy: no se pudo conectar a PostgreSQL: %s", e)
            cwriter.close()
            return
        self.conexiones += 1
        await asyncio.gather(self._pump(creader, uwriter), self._pump(ureader, cwriter),
                             return_exceptions=True)

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                data = await reader.read(_CHUNK)
                # Durante el corte, ni los datos ni el cierre cruzan la red.
                await self._abierto.wait()
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
