# ADR-009: autenticación por token con roles, token de clúster y autorización en interceptores

- **Estado:** propuesta
- **Fecha:** 2026-12-19
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-10, RNF-08, I-09, BIT-86

## Contexto

El perfil completo del contrato exige que cada llamada lleve un token, que el
token identifique un principal con uno de los roles `producer`, `consumer`,
`admin` o `node`, y que un token ausente, inválido o con un rol insuficiente
reciba `ERROR_CODE_PERMISSION_DENIED` antes de ejecutar la operación. Los
errores no pueden revelar el token y las acciones administrativas deben
quedar auditadas. El prototipo no tenía ninguna autenticación.

Además de los clientes, los nodos se llaman entre sí: Raft, el controlador y
la replicación. Si esos servicios aceptaran las credenciales de un cliente, un
cliente podría votar en Raft o registrarse como nodo.

El despliegue es local, sin servicios hospedados, y el curso no admite
dependencias que resuelvan decisiones de diseño distribuido.

## Decisión

- **Tokens opacos por principal.** Cada principal tiene un token aleatorio y
  un rol. El cliente lo envía en el metadato gRPC `authorization` como
  `Bearer <token>`.
- **Archivo de tokens con hashes.** Los tokens de cliente se declaran en un
  archivo JSON local: nombre, rol y el hash SHA-256 del token en
  hexadecimal, nunca el token. El archivo se rechaza entero ante cualquier
  entrada mal formada, un nombre o un hash repetidos, o una entrada con el
  rol `node`.
- **Token de clúster aparte.** El rol `node` solo lo da el token de clúster,
  que comparten los nodos y que no puede coincidir con ningún token de
  cliente. Los nodos lo envían en todas sus llamadas internas.
- **Autorización en interceptores.** Un interceptor unario y otro de stream
  autentican y autorizan cada llamada antes del servicio. La tabla rol → RPC
  permitidas está en un único sitio (`internal/auth/policy.go`); lo que no
  está en ella está prohibido.
- **Comparación en tiempo constante.** El hash del token presentado se
  compara con `subtle.ConstantTimeCompare` contra todos los guardados, sin
  parar en el primero que coincide.
- **Respuesta al rechazo.** Si la respuesta de la RPC tiene el campo `error`
  del contrato, el interceptor la devuelve con
  `ERROR_CODE_PERMISSION_DENIED`, como cualquier otro error de dominio; si no
  (Raft), el estado gRPC `PermissionDenied`.
- **Auditoría.** Cada rechazo y cada acción administrativa que cambia el
  estado dejan un evento estructurado con el principal, el rol, la operación,
  el motivo o el resultado, el origen y el identificador de la petición. El
  token y su hash nunca se anotan.

## Alternativas consideradas

- **Sin autenticación.** Es lo que basta para el perfil básico, pero no
  cumple el perfil completo ni separa a los clientes de los nodos.
- **TLS mutuo con certificados por principal.** Protegería además los tokens
  en tránsito, pero exige una autoridad de certificación, emitir y renovar
  certificados y llevar el rol dentro del certificado. Es más infraestructura
  de la que pide un despliegue local; queda como mejora compatible, porque la
  tabla de autorización no cambiaría.
- **Tokens firmados (JWT o similares).** Permitirían caducidad y no
  necesitarían una lista en el servidor, pero añaden claves de firma, su
  rotación y la validación del formato, y una revocación exige igualmente una
  lista. Con pocos principales fijos, una lista de hashes es más simple.
- **Hash lento (bcrypt, argon2) en lugar de SHA-256.** Tiene sentido para
  contraseñas elegidas por personas. Los tokens son aleatorios con al menos
  128 bits de entropía, así que no hay diccionario que probar, y un hash lento
  encarecería cada llamada.
- **Archivo en YAML.** La guía del proyecto lo sugiere, pero la biblioteca
  estándar de Go no lee YAML. JSON evita una dependencia y el archivo tiene la
  misma información.
- **Autorización dentro de cada servicio.** Repartiría la decisión por el
  código y haría fácil olvidarla en una RPC nueva. Con los interceptores y una
  tabla única, una prueba puede recorrer todos los métodos de los protos y
  fallar si alguno queda sin decidir.

## Consecuencias y límites

- Una llamada rechazada nunca alcanza al servicio, así que no puede cambiar el
  estado: la propiedad se cumple por construcción, no por disciplina de cada
  servicio.
- Los tokens viajan en claro: en una red no confiable podrían capturarse y
  reutilizarse. La autenticación tampoco impide repetir una petición
  capturada; eso lo evitan el `request_id` de las operaciones
  administrativas y, en `Produce`, la deduplicación por identidad de
  productor.
- No hay rotación ni caducidad de tokens: cambiar el archivo exige reiniciar
  el nodo. No hay permisos por tema.
- Un nodo con el token de clúster puede hacer todo lo interno; los nodos
  bizantinos quedan fuera del modelo.
- La decisión deja de ser suficiente si el sistema se despliega en una red
  compartida (hace falta TLS) o si los principales cambian a menudo (hace
  falta gestión de identidades).

## Verificación

- Pruebas de `internal/auth`: la tabla frente al contrato y frente a todos los
  métodos de los tres protos; la carga de tokens; y los interceptores sobre un
  servidor gRPC real con servicios que cuentan sus llamadas, para demostrar
  que una llamada rechazada no los alcanza y que la auditoría no contiene
  secretos.
- El experimento de F20 contra un clúster real.
- La comprobación 10 de `contracttest/`.

## Trazabilidad

- Requisitos: RF-10, RNF-08; propiedad I-09.
- Contrato: «Administración y autenticación».
- Modelo de confianza: [`docs/confianza.md`](../confianza.md).
- Código: `internal/auth`.
