# ADR-022: plazos de reconexión entre nodos

- **Estado:** propuesta
- **Fecha:** 2026-12-27
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-04, RF-05, F1, F15

## Contexto

Los nodos se llaman entre sí por gRPC: Raft, el controlador y la copia de las
particiones. Cuando una conexión falla, gRPC espera antes de repetirla, y esa
espera crece con cada fallo: por defecto, desde 1 s hasta 120 s.

Un nodo que se reinicia no queda disponible hasta aplicar los metadatos que
incluyen su registro, y se los envía el líder de Raft. Si el nodo estuvo caído
mucho tiempo, el líder puede tardar hasta dos minutos en volver a llamarlo. En
EXP-051, tras 12 s de caída, tardó unos 4 s; en una ejecución de EXP-052, tras
15 s, un nodo tardó 12 s en volver a estar disponible. Nada confirmado se
pierde, pero la partición sigue mientras tanto con una copia menos.

## Decisión

Todas las conexiones entre nodos usan los mismos plazos, que `bitacorad` fija
en un solo sitio:

- la primera espera es de 100 ms, y cada una es 1,6 veces la anterior, hasta
  **1 s**, con un ±20 % al azar;
- un intento de conexión que no se completa en 2 s se abandona.

Solo se repite la conexión. gRPC no reintenta ninguna petición: eso lo decide
cada componente.

## Alternativas consideradas

- **Los plazos por defecto.** Están pensados para muchos clientes frente a un
  servidor; aquí retrasan la vuelta de un nodo más cuanto más dura su caída.
- **Reiniciar la espera cuando el nodo se registra.** Es más rápido, pero une
  el controlador con el transporte de Raft, y no sirve si el registro lo recibe
  un nodo distinto del que debe llamarlo.
- **Una opción de configuración.** Nadie ha necesitado otro valor, y uno mal
  elegido devuelve el problema.

## Consecuencias y límites

- Un nodo que vuelve recibe la llamada de los demás en 1,2 s como mucho si la
  conexión se rechaza, y en unos 3 s si la red perdía los paquetes en silencio.
- Hacia un nodo caído se hace alrededor de un intento por segundo y conexión,
  más de lo que recomienda la especificación de gRPC. Con cinco nodos la carga
  es despreciable; con cientos habría que revisar el valor.
- Los clientes externos conservan sus propios plazos.

## Verificación

- `tests/faults/reconnect_test.go`: un nodo caído durante 17 s queda disponible
  en menos de 5 s al volver. En tres repeticiones tarda 1,0 s; con los plazos
  por defecto, 9,0 s.

## Trazabilidad

- Código: `cmd/bitacorad/main.go`.
- Relacionados: ADR-004 (Raft propio para los metadatos), ADR-018 (ISR
  dinámico).
