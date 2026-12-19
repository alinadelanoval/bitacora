# internal/controller

Registro de nodos y sesiones del clúster. Lo ejecuta cada nodo, pero solo
actúa el controlador activo (`metadata.MetadataLog.IsController`).

- `controller.go`: `Controller`.
  - `Register` registra un nodo con su dirección para clientes y su
    encarnación, un identificador aleatorio de su proceso, mediante el
    comando `RegisterBroker`, y devuelve su epoch. Repetir el registro con la
    misma encarnación devuelve el mismo epoch; con otra, mientras la sesión
    anterior siga viva, se rechaza.
  - `Heartbeat` renueva la sesión de un nodo y, cuando el nodo ha aplicado
    los metadatos hasta su propio registro, propone `UnfenceBroker`. Un epoch
    que no coincide con el registrado se rechaza: el nodo debe registrarse de
    nuevo.
  - `Run` revisa las sesiones cada 500 ms y propone `FenceBroker` para cada
    nodo disponible que lleve 6 s sin heartbeats. Las sesiones viven solo en
    la memoria del controlador y se miden con su reloj monótono; un
    controlador nuevo empieza con todas renovadas, de modo que ningún nodo se
    cerca antes de 6 s desde el cambio.
- `topics.go`: `CreateTopic`. Valida el nombre (reglas de
  `docs/contract.md`) y el número de particiones, reparte las réplicas en
  anillo entre los nodos disponibles (`internal/assign`), empezando tras las
  particiones que ya existen, y propone el comando `CreateTopic` con el
  `request_id` del cliente. El factor de replicación debe estar entre 1 y el
  número de nodos registrados y sin cercar. Si el tema existe y lo creó el
  mismo `request_id` con los mismos parámetros, devuelve el tema sin
  escribir; con otro `request_id` u otros parámetros, `ErrTopicExists`. Dos peticiones simultáneas con el mismo nombre pasan las
  dos la comprobación previa, pero la máquina de estados solo aplica la
  primera.
- `forward.go`: `Forwarder`, que lleva al controlador activo un
  `CreateTopic` recibido en cualquier nodo: lo atiende en local si este nodo
  es el controlador y, si no, llama al servicio interno del líder de Raft y
  sigue las redirecciones `NOT_CONTROLLER` hasta el plazo de la petición.
  Repite tras un fallo solo si es seguro: tras `NOT_CONTROLLER`, que no
  escribe nada, o si la petición lleva `request_id`.
- `grpc.go`: el servicio interno `bitacora.controller.v1.Controller`
  (`proto/bitacora/controller/v1`), que no forma parte del contrato público.
  Los errores viajan como `bitacora.v1.ErrorCode`. Un nodo que no es el
  controlador responde `ERROR_CODE_NOT_CONTROLLER` con `controller_id` y, si
  conoce su dirección para clientes, la añade en el trailer
  `bitacora-controller`. `ClusterStatus` responde con la imagen de metadatos
  local, el papel en Raft y el término. `CreateTopic` es la entrada del
  reenvío: devuelve además el índice del log de la imagen con la que
  respondió.
- `agent.go`: `Agent`, que en cada nodo registra el proceso al arrancar y
  envía un heartbeat cada segundo. Sigue las redirecciones
  `NOT_CONTROLLER`, prueba el siguiente nodo si uno no responde y se registra
  de nuevo si el controlador ya no reconoce su epoch. Los clientes gRPC se
  crean sin reintentos automáticos ni configuración de servicio.
