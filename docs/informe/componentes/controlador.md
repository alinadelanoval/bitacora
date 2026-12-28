# Controlador

## Responsabilidad

Lleva la membresía del clúster y decide quién lidera cada partición: registra
los nodos, vigila sus sesiones, cerca a los que dejan de latir (los declara no
disponibles), elige una líder
nueva cuando la anterior queda cercada, crea los temas y asigna los
identificadores de productor. Todas sus decisiones se escriben en el log de
metadatos. No toca los datos de las particiones.

## Ubicación

Paquete `internal/controller`. El código corre en todos los nodos, pero solo
actúa el controlador activo: el líder de Raft que ya ha aplicado su barrera. En
cada nodo, el `Agent` registra el proceso y envía su latido.

## Entradas y salidas

- **Entradas:** `Register` y `Heartbeat` de los agentes de cada nodo;
  `CreateTopic`, `ElectLeader` e `InitProducerId`, que cualquier nodo reenvía
  por el servicio interno `bitacora.controller.v1.Controller`.
- **Salidas:** los comandos `RegisterBroker`, `FenceBroker`, `UnfenceBroker`,
  `LeaderChange`, `IsrChange`, `CreateTopic` y `AllocateProducerID`. Un nodo
  que no es el controlador responde `NOT_CONTROLLER` con el controlador que
  conoce.

## Estado

- **Replicado** (en el log de metadatos): todo lo que decide.
- **En memoria:** el momento del último latido de cada nodo, medido con el reloj
  monótono del controlador. No se replica: un controlador nuevo empieza con
  todas las sesiones renovadas.

## Dependencias y protocolo

Depende del log de metadatos para leer la imagen y escribir sus decisiones, y de
los agentes para saber qué nodos viven. Los agentes laten cada segundo; si un
nodo no responde, prueban el siguiente y siguen las redirecciones
`NOT_CONTROLLER`.

## Cómo decide

| Decisión | Cuándo | Con qué información |
|---|---|---|
| Registrar un nodo | Al recibir `Register` | La encarnación del proceso: un proceso nuevo con la sesión anterior viva se rechaza. La época del nodo es el índice de su registro |
| Descercar | En un latido, cuando el nodo ya ha aplicado los metadatos hasta su propio registro | La imagen y el índice que informa el nodo |
| Cercar | Cada 500 ms, para cada nodo disponible con más de 6 s sin latido | Sus sesiones en memoria |
| Elegir líder | Tras cada revisión de sesiones, para cada partición cuya líder esté cercada o que no tenga líder | La imagen: la primera réplica no cercada del ISR, con la época siguiente; si no queda ninguna, la partición se queda sin líder hasta que vuelva una, aunque sea la antigua líder ([ADR-014](../../decisions/ADR-014-eleccion-de-lider-al-cercar.md)) |
| Sacar del ISR | Igual, para cada seguidora cercada | La imagen |
| Crear un tema | Al recibir `CreateTopic` | Los nodos disponibles; las réplicas se reparten en anillo y el factor de replicación no puede superar los nodos disponibles ([ADR-008](../../decisions/ADR-008-creacion-de-temas.md)) |
| Asignar un identificador de productor | Al recibir `InitProducerId` | El contador replicado; repetir el mismo `request_id` devuelve el mismo identificador |

La reparación decide con la imagen, no con lo que acaba de cercar, de modo que
un controlador nuevo termina lo que el anterior dejó a medias.

## Por qué este diseño

Un único decisor elegido por Raft evita que dos nodos elijan líderes distintos
para la misma partición: cada elección es un comando con su época, y la máquina
de estados rechaza la que se decidió sobre una época antigua. La alternativa,
que cada partición eligiera su líder entre sus réplicas, exigiría un consenso
por partición. El compromiso es que cambiar de líder espera a una escritura en
la mayoría, y que el tiempo de recuperación incluye el plazo de sesión de 6 s.

## Ante un fallo

- **Cae un nodo:** a los 6 s se cerca y, en la misma revisión, sus particiones
  reciben otra líder del ISR. Los clientes que escribían a la antigua reciben
  `NOT_LEADER` o un error de red, piden metadatos y siguen con la nueva.
- **Un nodo queda aislado pero vivo:** se cerca igual, porque el controlador no
  distingue silencio de caída. Su réplica líder ya no puede confirmar: le
  faltan las seguidoras del ISR.
- **Cae el controlador:** Raft elige otro líder, que aplica su barrera y
  continúa con la misma imagen. Durante unos segundos no se crean temas ni se
  cambian líderes; los datos se siguen escribiendo en las particiones con líder.
  Ningún nodo se cerca antes de 6 s desde el cambio.
- **El controlador queda en minoría:** pierde el liderazgo de Raft y deja de
  decidir; la mayoría elige otro.
