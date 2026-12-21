# internal/auth

Autenticación y autorización por token de cada llamada gRPC, antes de que
llegue al servicio. El modelo de confianza está en
[`docs/confianza.md`](../../docs/confianza.md) y la decisión en
[ADR-009](../../docs/decisions/ADR-009-autenticacion-por-token.md).

- `policy.go`: los roles (`producer`, `consumer`, `admin`, `node`) y la tabla
  rol → RPC permitidas, el único sitio que la define. Una entrada que termina
  en `/` permite un servicio entero; lo que no está en la tabla está prohibido.
- `tokens.go`: `LoadTokens` lee el archivo de tokens de los clientes (JSON con
  el hash SHA-256 de cada token, nunca el token) y le añade el token de
  clúster, el único que da el rol `node`. `Authenticate` compara en tiempo
  constante con todos los hashes.
- `interceptor.go`: `Authorizer`, con un interceptor unario y otro de stream.
  Leen `authorization: Bearer <token>`, resuelven el principal y aplican la
  tabla. Una llamada rechazada no llega al servicio: si su respuesta tiene el
  campo `error` del contrato, recibe `ERROR_CODE_PERMISSION_DENIED`; si no, el
  estado gRPC `PermissionDenied`. El principal queda en el contexto
  (`FromContext`) para los servicios.
- `credentials.go`: `WithToken`, la opción de conexión con la que un cliente o
  un nodo envía su token en cada llamada.

## Archivo de tokens

```json
{"principals": [
  {"name": "svc-pedidos", "role": "producer", "token_sha256": "<sha256 del token en hexadecimal>"},
  {"name": "operadora", "role": "admin", "token_sha256": "<…>"}
]}
```

El archivo se rechaza entero ante una entrada mal formada, un nombre o un hash
repetidos, el nombre reservado `cluster` o el rol `node`.

## Auditoría

Cada rechazo deja un evento `auditoría` en `Warn` con `event=denied`, el
motivo (`sin credenciales`, `credenciales mal formadas`, `token desconocido`
o `rol insuficiente`), la operación, el principal y su rol si se
identificaron, la dirección de origen y el `x-request-id` si lo hay. Cada
`CreateTopic`, `ResetGroupOffsets` y `ElectLeader` permitido deja un evento en `Info` con
`event=allowed` y su resultado. Ni el token ni su hash se anotan nunca.

## Uso en `bitacorad`

`bitacorad --tokens tokens.json --cluster-token-file cluster-token` instala
el autorizador en sus dos servidores y envía el token de clúster con
`WithToken` en todas sus llamadas a otros nodos (el transporte Raft, el agente
de registro y el reenvío al controlador). Los clientes envían el suyo con
`client.WithToken` de `pkg/client`; la CLI, con `--token` o la variable
`BITACORA_TOKEN`. `make cluster` crea los tokens del clúster local en
`data/dev/cluster/auth/`.
