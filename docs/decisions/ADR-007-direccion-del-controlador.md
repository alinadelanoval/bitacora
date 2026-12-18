# ADR-007: dirección del controlador en NOT_CONTROLLER y estado del controlador

- **Estado:** propuesta
- **Fecha:** 2026-12-18
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, RNF-02, AI-06, BIT-40

## Contexto

Las operaciones de metadatos solo las atiende el controlador activo: el líder
del grupo Raft de metadatos, una vez ha aplicado una barrera propuesta en su
término. Un nodo que no lo es debe responder `ERROR_CODE_NOT_CONTROLLER` y
decir dónde está el controlador, para que el cliente no tenga que probar
nodo por nodo.

Los mensajes del contrato llevan el error en un campo `ErrorCode`, pero
ninguno tiene sitio para una dirección, y el contrato 1.0 está congelado.

El controlador mantiene además dos estados con duraciones distintas: el
registro de cada nodo (identificador, dirección para clientes, encarnación,
epoch y si está cercado), que se replica por Raft, y su sesión (la hora del
último heartbeat), que no.

## Decisión

1. **Dirección en el trailer.** Un nodo que responde
   `ERROR_CODE_NOT_CONTROLLER` añade a la respuesta gRPC el metadato de cola
   (*trailer*) `bitacora-controller`, con la dirección para clientes del
   controlador conocido. Si no conoce controlador, o el controlador aún no se
   ha registrado, el trailer no se envía y el cliente prueba con otro nodo. Los
   mensajes del contrato no cambian.
2. **Servicio interno `Controller`** (`proto/bitacora/controller/v1`), en el
   puerto de Raft de cada nodo, fuera del contrato público: `RegisterBroker`,
   `BrokerHeartbeat` y `ClusterStatus`. Sus respuestas usan el mismo
   `ErrorCode` y la misma convención del trailer, y llevan además
   `controller_id` para los nodos, que conocen las direcciones internas.
3. **Epoch y encarnación.** El epoch de un nodo es el índice del log de su
   registro, así que crece con cada encarnación sin estado adicional. La
   encarnación es un identificador aleatorio del proceso, que hace idempotente
   el reintento del registro. Un nodo registrado empieza cercado y deja de
   estarlo cuando ha aplicado sus metadatos hasta su propio registro.
4. **Sesiones solo en memoria.** Heartbeat cada segundo; un nodo disponible
   que pasa 6 s sin heartbeats se cerca con `FenceBroker`. Un controlador nuevo
   concede a todos los nodos disponibles un periodo de gracia de 6 s antes de
   cercar a ninguno.
5. **Imagen sin instantáneas.** La imagen de metadatos vive en memoria y se
   reconstruye al arrancar aplicando el log entero.

## Alternativas consideradas

- **Campo `controller_addr` en las respuestas del contrato:** visible en el
  `.proto`, pero exige una versión nueva del contrato y regenerar los clientes.
- **Solo el código, sin dirección:** no cambia nada, pero obliga al cliente a
  recorrer los nodos para encontrar al controlador.
- **Sesiones replicadas por Raft:** una escritura en disco por heartbeat de
  cada nodo, y aun así inútiles tras un cambio de controlador, porque la hora
  la mide el reloj de otro proceso.
- **Instantáneas de la imagen:** acotan el arranque, pero exigen un formato en
  disco más y `InstallSnapshot` en Raft.

## Consecuencias y límites

- Un cliente que no lea el trailer sigue funcionando: recibe el código y
  reintenta en otro nodo.
- Durante la barrera de un controlador recién elegido, sus respuestas llevan
  `ERROR_CODE_NOT_CONTROLLER` sin trailer.
- Tras un cambio de controlador, un nodo caído justo antes se cerca hasta 6 s
  más tarde que con el controlador anterior.
- El arranque crece con la longitud del log de metadatos. Se revisa si un
  experimento muestra arranques de segundos o si alguna operación frecuente
  pasa a escribirse en ese log.

## Verificación

- `internal/metadata`: imagen inmutable, epoch igual al índice, registro
  idempotente, epoch obsoleto rechazado, reconstrucción tras reiniciar.
- `internal/controller`: registro, cercado tras el plazo, gracia de un
  controlador nuevo y trailer `bitacora-controller` en una respuesta
  `ERROR_CODE_NOT_CONTROLLER`.
- `tests/faults/controller_test.go`, con cinco procesos: registro de los
  cinco, respuesta de un nodo que no es el controlador con la dirección del
  controlador, cercado de un proceso detenido y cambio de controlador.

## Trazabilidad

Issue #27 (BIT-40). Contrato: `proto/bitacora/v1/bitacora.proto`,
`ErrorCode`. Servicio interno: `proto/bitacora/controller/v1/controller.proto`.
