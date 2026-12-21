# ADR-011: crear un tema es asíncrono en los líderes

- **Estado:** propuesta
- **Fecha:** 2026-12-20
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-01, RF-02, RF-03, BIT-30, BIT-31, BIT-41, BIT-42, BIT-50

## Contexto

En la versión nativa, `CreateTopic` responde cuando el tema está en los
metadatos del nodo que atiende la petición (ADR-008). Cada nodo abre después
las réplicas que le tocan, al aplicar esos metadatos. Entre la respuesta de
`CreateTopic` y el momento en que el líder de una partición abre su réplica
pasa un tiempo corto: en local, entre 0,2 y 20 ms, y siempre menos de 1 s.

Si en ese hueco llega un `Produce` o un `Fetch` a esa partición, el líder no
la tiene abierta y responde `ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION`; si su copia
de los metadatos va algo más atrasada, puede responder `ERROR_CODE_NOT_LEADER`.
`contracttest/` crea cada tema y escribe enseguida, así que, con un clúster
recién arrancado, las pruebas de `Produce` y `Fetch` fallaban contra
`bitacorad`.

En el prototipo no pasaba: `CreateTopic` no respondía hasta que las réplicas
estaban arrancadas. El contrato 1.0 no dice cuál de los dos comportamientos es
el correcto: solo que el tema es visible después en `GetMetadata`.

## Decisión

1. **El contrato lo hace explícito:** `CreateTopic` responde cuando el tema
   está en los metadatos; cada partición acepta operaciones cuando su líder la
   ha abierto. Justo después de crear un tema, una operación sobre una de sus
   particiones puede recibir `UNKNOWN_TOPIC_OR_PARTITION` o `NOT_LEADER`, y el
   cliente la reintenta tras refrescar los metadatos. Una implementación en la
   que el tema es utilizable al responder, como el prototipo, también cumple.
2. **`contracttest/` espera** a que cada partición de un tema recién creado
   responda en su líder antes de empezar la prueba. La espera solo decide
   cuándo empieza la prueba; ninguna aserción cambia.
3. **El productor y el consumidor de `pkg/client`** reintentan esos dos códigos
   tras refrescar los metadatos, con retroceso y un presupuesto.

## Alternativas consideradas

- **`CreateTopic` síncrono en la versión nativa**, que no respondiera hasta
  que todos los líderes hubieran abierto su réplica. Conserva el
  comportamiento del prototipo, pero el nodo que atiende la petición no sabe
  cuándo los demás han abierto sus réplicas: haría falta un mensaje nuevo de
  cada líder al controlador y un plazo para los líderes caídos. Además, un
  cliente tiene que tolerar `NOT_LEADER` de todos modos, porque el líder de una
  partición puede cambiar en cualquier momento.
- **Que el líder espere** a abrir la réplica antes de responder. El líder
  tampoco puede distinguir, sin esperar, un tema recién creado que todavía no
  conoce de uno que no existe, y un `Produce` a un tema inexistente tardaría
  todo su `timeout_ms` en fallar.
- **Reintentar en cada prueba de `contracttest/`.** Repartiría la misma espera
  por todas las pruebas y mezclaría la preparación con lo que se comprueba.

## Consecuencias y límites

- Es el mismo comportamiento que Kafka: crear un tema no garantiza que sus
  particiones estén listas en el instante de la respuesta, y los clientes
  reintentan.
- Un cliente que no reintente puede ver un error justo después de crear un
  tema. Los clientes de este repositorio reintentan.
- Si un líder no abre su réplica (por ejemplo, porque no puede crear su
  carpeta), la partición queda inutilizable hasta la siguiente imagen de
  metadatos; `contracttest/` lo detecta como un fallo a los 60 s.

## Verificación

- `make contract-native`: tres ejecuciones seguidas con clústeres recién
  arrancados, con todas las pruebas de `Produce`, `Fetch`, `CreateTopic`,
  `GetMetadata` e `InitProducerId` superadas.
- `make contract` contra el prototipo: 13 de 13, igual que antes de la espera.

## Trazabilidad

- Contrato: «Operaciones», fila de `CreateTopic`, y la nota sobre crear un tema.
- Código: `contracttest/env_test.go` (`waitUsable`).
- Relacionados: ADR-008 (creación de temas), ADR-010 (nodos en `GetMetadata`).
