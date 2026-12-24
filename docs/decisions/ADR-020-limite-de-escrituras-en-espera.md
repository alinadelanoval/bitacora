# ADR-020: límite de escrituras en espera por nodo

- **Estado:** propuesta
- **Fecha:** 2026-12-24
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** F16, F17, BIT-87

## Contexto

`bitacorad` aceptaba todas las peticiones `Produce`. Con `ACKS_ALL`, cada una
espera, con su lote en memoria, a que lo copien las réplicas sincronizadas. Si
la copia se frena (una seguidora pausada, un disco lento), las escrituras en
espera crecen sin límite: más memoria, más latencia para todas y, si los
clientes reintentan al vencer su plazo, todavía más carga (F17). El prototipo
tenía la cola de cada actor, también sin límite.

El contrato no tiene un código para «no cabe», y `REQUEST_TIMED_OUT`
significa «pudo escribirse», que no es el caso.

## Decisión

1. **Un máximo de escrituras en espera por nodo** (`--max-pending-writes`,
   500 por defecto, 0 sin límite), en el servicio `Log`. Cuenta lo que está
   dentro de `Produce`, esperando a escribirse o a confirmarse, y lo que sigue
   escribiéndose con `ACKS_NONE` después de responder.
2. **Rechazo inmediato y antes de escribir.** Por encima del máximo, `Produce`
   responde en el acto el estado gRPC `RESOURCE_EXHAUSTED`, sin tocar el log:
   la escritura es **fallida**, no indeterminada, y nunca aparece al leer.
3. **El cliente reintenta** con retroceso exponencial y jitter, dentro de su
   presupuesto de reintentos, y sin refrescar los metadatos, porque la líder no
   ha cambiado: refrescarlos añadiría peticiones justo cuando el nodo no da más
   de sí.
4. **El registro no se inunda.** Cada rechazo va a `Debug`; el principio y el
   fin de cada sobrecarga, a `Warn` e `Info`.
5. **El contrato lo aclara** en «Errores» sin añadir ningún código a la lista.

## Alternativas consideradas

- **`MaxConcurrentStreams` de gRPC.** Limita cada conexión, no el nodo: muchos
  clientes lo superan juntos.
- **Una cola acotada con espera.** Retrasa en lugar de rechazar: el cliente no
  se entera hasta que vence su plazo y entonces no sabe si se escribió.
- **Créditos o control de flujo por cliente.** Más preciso, pero exige
  cambiar el contrato y el cliente, y no cabe en el plazo.
- **Un código nuevo en el contrato** (como `THROTTLING_QUOTA_EXCEEDED` de
  Kafka). Cambiaría la lista cerrada de códigos y la API congelada; el estado
  gRPC dice lo mismo.
- **Limitar por memoria.** Más fiel al recurso, pero el tamaño de los lotes ya
  está acotado por el contrato y contar escrituras es más fácil de razonar y
  de medir.

## Consecuencias y límites

- La memoria que retienen las escrituras en espera queda acotada por el máximo
  por el tamaño máximo de un lote.
- El máximo es por nodo, no por partición: una partición frenada puede ocupar
  todos los huecos y hacer que se rechacen escrituras de otras que sí avanzan.
  La campaña (F16) dirá si hace falta repartirlo.
- 500 es un punto de partida: el experimento F16 lo ajusta.
- Las lecturas y los grupos no se limitan.

## Verificación

- `internal/server/load_test.go`: con una seguidora que no copia y un máximo de
  3, quedan 3 escrituras en espera y las 20 siguientes reciben
  `RESOURCE_EXHAUSTED` en menos de 50 ms sin escribir; al vencer las admitidas,
  el nodo vuelve a admitir; `ACKS_NONE` ocupa su hueco hasta terminar; una
  petición inválida lo suelta; sin máximo no se rechaza nada; la sobrecarga se
  anota al empezar y al terminar.
- `pkg/client`: el productor reintenta sin refrescar los metadatos y el lote
  queda una vez; con la sobrecarga sostenida, se agota el presupuesto y el
  error no es indeterminado.
- `tests/faults/load_test.go`: cinco procesos con un máximo de 20 y una
  seguidora pausada con `SIGSTOP`; de una ráfaga de 100 escrituras `ACKS_ALL`,
  20 esperan y 80 se rechazan en unos 3 ms; ninguna rechazada aparece al leer,
  y al continuar la seguidora las escrituras vuelven a confirmarse en su
  tiempo normal.

## Trazabilidad

- Contrato: «Versión» y «Errores».
- Código: `internal/server/load.go` y `log.go`, `internal/server/logging.go`,
  `pkg/client/producer.go`, `cmd/bitacorad`.
- Relacionados: ADR-013 (confirmación con las réplicas sincronizadas).
