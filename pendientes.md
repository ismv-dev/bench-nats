# pendientes
## Implementar
- agregar parámetros para cambiar max_deliver y ack_wait en ui (al ejecutar pruebas de falla de escritura a bd los mensajes entran a DLQ porque max_deliver es muy bajo)
Agregar nuevas fallas:
- corte de conexión de red a bd
- reinicio de nats en operación
- ráfagas periódicas
- publicación sin confirmación al productor (productor muere antes de puback)
- se cuelga el bucle de consumo (proceso zombi) api consumidora responde pero no procesa

## Presentación (no tomar en cuenta)
ppt 5 slides
1. que es nats
2. pruebas
3. conclusiones