# D. Decisiones

Las decisiones de arquitectura están en [`../../decisions/`](../../decisions/README.md),
cada una en su registro (ADR), con las alternativas que se descartaron. Esta tabla
dice dónde se explica cada una en el informe.

| ADR | Decisión | Dónde se explica |
|---|---|---|
| [ADR-001](../../decisions/ADR-001-formato-de-lote-en-el-contrato.md) | Los registros viajan y se guardan en un formato de lote binario con CRC | Parte 1 (I-05); ficha de almacenamiento |
| [ADR-002](../../decisions/ADR-002-reconciliacion-incremental-de-grupos.md) | Los grupos se reparten de forma incremental, sin detener a todos los miembros | Ficha del coordinador de grupos |
| [ADR-003](../../decisions/ADR-003-nombres-de-tema-y-de-grupo.md) | Reglas para los nombres de tema y de grupo | Ficha del controlador |
| [ADR-004](../../decisions/ADR-004-raft-propio-para-los-metadatos.md) | Los metadatos se replican con una implementación propia de Raft | Parte 2; ficha de Raft |
| [ADR-005](../../decisions/ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md) | Cinco votantes, para tolerar dos fallos | Partes 2 y 5; ficha de Raft |
| [ADR-006](../../decisions/ADR-006-recuperacion-del-log-de-metadatos.md) | El log de metadatos se recupera del disco y un nodo sin identidad no arranca | Parte 2 (despliegue); ficha de Raft |
| [ADR-007](../../decisions/ADR-007-direccion-del-controlador.md) | `NOT_CONTROLLER` lleva la dirección del controlador; la imagen se reconstruye al arrancar | Ficha de metadatos |
| [ADR-008](../../decisions/ADR-008-creacion-de-temas.md) | Las réplicas se reparten en anillo y la creación se deduplica por `request_id` | Ficha del controlador |
| [ADR-009](../../decisions/ADR-009-autenticacion-por-token.md) | Autenticación por token con roles y token de clúster | Parte 1 (I-09); ficha de autenticación |
| [ADR-010](../../decisions/ADR-010-nodos-en-getmetadata.md) | `GetMetadata` devuelve los nodos con su dirección | Parte 4, paso 1 |
| [ADR-011](../../decisions/ADR-011-creacion-de-temas-asincrona-en-los-lideres.md) | Crear un tema es asíncrono en las líderes | Ficha de replicación |
| [ADR-012](../../decisions/ADR-012-replicacion-por-pull-con-lotes.md) | Las seguidoras piden a la líder los lotes tal como están en disco | Parte 4, paso 3; ficha de replicación |
| [ADR-013](../../decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md) | Se confirma con todas las réplicas del ISR y un mínimo de dos | Partes 1 (I-03) y 4, paso 4 |
| [ADR-014](../../decisions/ADR-014-eleccion-de-lider-al-cercar.md) | Al cercar un nodo, sus particiones reciben otra líder del ISR con la época siguiente | Partes 4 y 5; ficha del controlador |
| [ADR-015](../../decisions/ADR-015-copia-por-la-direccion-interna.md) | La copia entre réplicas usa la dirección interna | Parte 2 |
| [ADR-016](../../decisions/ADR-016-coordinador-en-el-controlador.md) | Los grupos los coordina el controlador activo | Ficha del coordinador de grupos |
| [ADR-017](../../decisions/ADR-017-epoca-de-lider-en-produce-y-fetch.md) | Cada escritura y cada lectura llevan la época de la líder, y otra época se rechaza | Parte 4, paso 2; ficha del servidor |
| [ADR-018](../../decisions/ADR-018-isr-dinamico.md) | La líder decide qué réplicas están al día y el controlador lo registra | Parte 5; ficha de replicación |
| [ADR-019](../../decisions/ADR-019-productor-idempotente.md) | Cada réplica recuerda los últimos lotes de cada productor para reconocer un reintento | Parte 4; ficha del productor |
| [ADR-020](../../decisions/ADR-020-limite-de-escrituras-en-espera.md) | Un nodo saturado rechaza escrituras en el acto, sin escribir nada | Parte 4, paso 2; ficha del servidor |
| [ADR-021](../../decisions/ADR-021-truncamiento-por-epoca.md) | Una réplica que vuelve borra lo que la líder no tiene antes de copiar | Parte 5; ficha de replicación |
| [ADR-022](../../decisions/ADR-022-plazos-de-reconexion.md) | Un nodo espera como mucho cerca de 1 s antes de volver a conectar con otro que ha caído | Anexo A (EXP-016, EXP-052) |
