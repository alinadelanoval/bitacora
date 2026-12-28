# Autenticación y autorización

## Responsabilidad

Decide, antes de que una llamada llegue a su servicio, quién la hace y si su rol
la permite. Deja un registro de auditoría de cada rechazo y de cada acción
administrativa. No cifra el tráfico ni impide que una petición capturada se
reenvíe: el [modelo de confianza](../../confianza.md) dice qué queda fuera.

## Ubicación

Paquete `internal/auth`, en el proceso `bitacorad` de cada nodo. Se instala como
interceptor de gRPC en los dos servidores del nodo, el de clientes y el interno.
La parte del cliente es una opción de conexión que añade el token a cada
llamada.

## Entradas y salidas

- **Entradas:** la cabecera `authorization: Bearer <token>` de cada llamada y el
  nombre de la operación.
- **Salidas:** la llamada sigue hacia su servicio, con la identidad de quien la
  hace, o se rechaza con `PERMISSION_DENIED` sin llegar a él. Los servicios
  cuya respuesta no tiene código de error del contrato, como Raft, devuelven el
  estado de gRPC equivalente.

## Estado

Dos archivos locales que el nodo lee al arrancar y guarda en memoria:

| Archivo | Contenido |
|---|---|
| `--tokens` | El nombre, el rol y el hash SHA-256 de cada token de cliente; nunca el token |
| `--cluster-token-file` | El token que comparten los nodos |

Nadie los cambia mientras el nodo funciona. No están en el log de metadatos:
quien despliega el clúster los reparte a cada nodo.

## Dependencias y protocolo

No depende de otros componentes ni consulta a otros nodos: cada nodo decide
solo, así que autenticar no añade viajes de red ni necesita al controlador.
Cuando un nodo reenvía una llamada, el primero comprueba el token del cliente y
el segundo, el token de clúster.

## Cómo decide

1. **Quién es.** Calcula el hash del token recibido y lo compara, en tiempo
   constante, con todos los guardados. Cada token identifica a un nombre con un
   único rol.
2. **Qué puede hacer.** Busca la operación en una tabla de roles. Lo que no está
   en la tabla está prohibido.

| Rol | Operaciones permitidas |
|---|---|
| Productor | `Produce`, `InitProducerId`, `GetMetadata` |
| Consumidor | `Fetch`, `ListOffsets`, `GetMetadata` y las de grupos |
| Administración | `CreateTopic`, `ResetGroupOffsets`, `GetMetadata`, `ListOffsets`, las consultas de estado y el cambio de líder |
| Nodo | Solo los servicios internos |

Ningún rol incluye a otro: quien administra no puede leer ni escribir registros.
El rol de nodo solo lo da el token de clúster, y el archivo de clientes se
rechaza entero si intenta asignarlo.

## Por qué este diseño

Los tokens opacos separan a los clientes entre sí y de los nodos sin exigir una
autoridad de certificación. TLS mutuo protegería además los tokens en la red,
pero pide emitir y renovar certificados. Los tokens firmados permitirían que
caduquen, a cambio de gestionar claves de firma. El compromiso aceptado es que
el token viaja en claro, dentro de una red de confianza
([ADR-009](../../decisions/ADR-009-autenticacion-por-token.md)).

Comprobar los permisos en un único punto, y no en cada servicio, evita que una
operación nueva quede abierta por olvido: una prueba recorre todas las
operaciones y falla si alguna no está decidida.

## Ante un fallo

- **Token ausente, desconocido o con un rol insuficiente.** `PERMISSION_DENIED`
  sin ningún efecto (I-09), y un evento de auditoría con el motivo, la operación
  y el origen, sin el token. Lo comprueba la operación no autorizada (EXP-006).
- **Archivo de tokens mal formado.** Se rechaza entero y el nodo no arranca: no
  funciona con una parte de los permisos.
- **Un nodo con otro token de clúster.** Los demás rechazan sus llamadas y no
  entra en el clúster.
- **Alguien reenvía una petición capturada.** El token es válido, así que se
  acepta. Lo que evita un segundo efecto es la propia operación: las
  escrituras con identidad de productor y las administrativas con `request_id`
  no se repiten; una escritura sin identidad sí se duplica (EXP-039).
- **Sin tokens configurados.** El nodo no autentica ninguna llamada y lo avisa
  al arrancar. Sirve para pruebas en una sola máquina.
