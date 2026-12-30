# ADR-008: creación de temas: reparto en anillo, deduplicación por request_id y reenvío al controlador

- **Estado:** propuesta
- **Fecha:** 2026-12-18
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-01, RF-11, I-08, BIT-41

## Contexto

`CreateTopic` es una operación del contrato público que cambia los metadatos.
Solo puede escribirla el controlador activo, pero el cliente puede llamar a
cualquier nodo y el contrato no incluye `ERROR_CODE_NOT_CONTROLLER` entre los
errores de esta operación. El contrato la declara reintentable con el mismo
`request_id` (I-08): si la respuesta se pierde después de que el tema quede
confirmado, el reintento no debe crear otro ni fallar con
`ERROR_CODE_TOPIC_ALREADY_EXISTS`. El consenso no resuelve esto por sí solo:
un comando confirmado cuyo resultado no llega al cliente vuelve al log si el
cliente lo repite.

Además hay que decidir dónde se calcula el reparto de réplicas y líderes y
qué factor de replicación se usa si el operador no indica otro, con cinco
nodos y el requisito de seguir funcionando tras dos fallos simultáneos.

## Decisión

1. **Reparto en anillo, calculado por el controlador.** Con los nodos
   disponibles (registrados y sin cercar) ordenados por identificador, la
   partición `p` recibe `nodes[(start + p + i) % n]` para `i = 0 … rf-1`; la
   primera réplica es la líder y el ISR empieza con todas las réplicas. `start`
   es el número de particiones que ya existen, de modo que las líderes de
   todos los temas siguen el anillo. El controlador calcula el reparto y lo
   escribe resuelto en el comando `CreateTopic`; la máquina de estados no lo
   recalcula.
2. **El factor de replicación debe estar entre 1 y el número de nodos
   disponibles**; fuera de ese rango, `ERROR_CODE_INVALID_REPLICATION_FACTOR`.
3. **El `request_id` se guarda en la fila del tema**, en la misma entrada del
   log que lo crea. Al aplicar un `CreateTopic` sobre un tema existente, la
   máquina de estados lo trata como reintento si trae el mismo `request_id` no
   vacío (no cambia nada) y lo rechaza si trae otro. El controlador hace la
   misma comprobación antes de proponer, para no escribir un reintento ya
   resuelto, y exige además los mismos parámetros: el mismo `request_id` con
   otro número de particiones o de réplicas es otra petición y recibe
   `ERROR_CODE_TOPIC_ALREADY_EXISTS`, como en el prototipo. El identificador
   dura lo que dura el tema.
4. **Cualquier nodo acepta `CreateTopic` y lo reenvía al controlador** por el
   servicio interno `Controller` (`CreateTopic`), siguiendo las redirecciones
   `NOT_CONTROLLER` hasta el plazo de la petición. Antes de responder, el
   nodo espera a que su imagen local llegue al índice de la respuesta del
   controlador, para que un `GetMetadata` posterior en el mismo nodo vea el
   tema. Solo repite tras un fallo cuando es seguro: tras `NOT_CONTROLLER` o
   si la petición lleva `request_id`.
5. **Factor de replicación por defecto 4** en la herramienta de operación: con
   cinco nodos, tras dos caídas cualesquiera quedan al menos dos réplicas de
   cada partición, que bastan para seguir admitiendo escrituras con
   `min.insync.replicas = 2`. El contrato no cambia: `replication_factor`
   sigue siendo obligatorio en la petición.
6. **Máximo de 1000 particiones por tema**; por encima,
   `ERROR_CODE_INVALID_REQUEST`. El reparto entero viaja en una sola entrada
   del log de metadatos, que no puede pasar del tamaño de un mensaje entre
   nodos ([ADR-004](ADR-004-raft-propio-para-los-metadatos.md)), y cada réplica
   abre sus propios archivos. Quien necesite más puede usar varios temas.

## Alternativas consideradas

- **Reparto en la máquina de estados**, a partir de la imagen. Funciona porque
  la imagen es igual en todos los nodos, pero ata los temas ya creados a la
  regla vigente: cambiar la regla en una versión nueva haría que dos nodos con
  versiones distintas aplicaran el mismo comando de forma distinta.
- **Reparto aleatorio con desplazamiento**, como el `StripedReplicaPlacer` de
  Kafka. Reparte igual de bien con muchos temas, pero no es reproducible en
  las pruebas y no aporta nada sin racks.
- **Validar el factor contra los nodos registrados**, como Kafka (que exige
  además una réplica sin cercar para la líder). Permitiría colocar réplicas en
  nodos caídos, que empezarían fuera de sincronía.
- **Tabla de `request_id` aparte**, con caducidad. Permite deduplicar
  operaciones que no dejan una fila propia, pero añade estado y una ventana
  tras la cual el reintento deja de ser seguro. Para `CreateTopic` la fila
  del tema ya es el lugar natural.
- **Responder `NOT_CONTROLLER` con la dirección del controlador**, como el
  servicio interno. Obligaría a cambiar el contrato y a que cada cliente
  implemente la redirección.
- **Factor por defecto 3**, el habitual en Kafka. Con dos caídas en las tres
  réplicas de una partición, queda una y las escrituras que exigen dos réplicas
  se rechazan. **Factor 5**: cada partición en todos los nodos; con un nodo
  caído no se podría crear ningún tema con el valor por defecto.

## Consecuencias y límites

- Dos peticiones simultáneas con el mismo `request_id` y parámetros
  distintos llegan las dos al log; la máquina de estados solo compara el
  identificador, así que la segunda cuenta como reintento de la primera.
- Un tema creado justo después de la caída de un nodo, antes de que su sesión
  caduque, puede recibir réplicas en ese nodo: aún cuenta como disponible.
- Dos peticiones simultáneas para temas distintos calculan el mismo `start`;
  el reparto sigue siendo válido, aunque menos equilibrado.
- El máximo es por tema, no por clúster: el número total de particiones no
  está acotado.
- Sin `request_id`, un fallo del canal deja el resultado indeterminado y el
  nodo no reintenta.
- El factor 4 multiplica por cuatro el almacenamiento y el tráfico de
  replicación de cada partición. `min.insync.replicas` se fija con la
  replicación de datos.

## Verificación

- `internal/assign`: anillo, equilibrio de líderes para todos los tamaños
  hasta cinco nodos, réplicas distintas y factores no válidos.
- `internal/metadata`: reintento con el mismo `request_id`, otro
  `request_id`, asignaciones no válidas y formato del comando.
- `internal/controller`: reparto entre temas, reintento sin escritura,
  peticiones simultáneas con el mismo nombre, factor por encima de los nodos
  disponibles y reenvío desde cualquier nodo.
- `contracttest` (`CreateTopic` y `GetMetadata`) contra cinco procesos
  `bitacorad`, apuntando a un nodo que no es el controlador.

## Trazabilidad

RF-01, RF-11, I-08; `docs/contract.md` («Operaciones», «Nombres»); escenarios
F8 y F9.
