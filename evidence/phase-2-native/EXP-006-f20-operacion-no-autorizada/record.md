# EXP-006: F20, operación no autorizada

- **Fase / implementación:** Go (`cmd/bitacorad`, `internal/auth`)
- **Issue y requisitos:** BIT-86 (#33); RF-10, RNF-08
- **Propiedades que pone a prueba:** `I-09` (una operación sin permiso se
  rechaza sin modificar el estado protegido y deja un evento de auditoría sin
  secretos)
- **Commit / versión:** código `15af98a`; arnés `abe1040`; predicción
  `f5213c2`; ejecutado el 2026-12-20 (23:03, UTC−4) sobre `f5213c2` con Go
  1.26.10 (linux/amd64)
- **Escenario (ID) y workload:** `F20`; tráfico autorizado de un productor
  durante el ataque
- **Afirmación bajo prueba:** con cinco procesos `bitacorad` con
  autenticación, un token de rol `consumer` que intenta `Produce` y
  `CreateTopic` recibe `ERROR_CODE_PERMISSION_DENIED` en todos los nodos, el
  estado no cambia, cada intento deja un evento de auditoría en el nodo que lo
  recibió y ni los logs ni las respuestas contienen un token. Lo mismo vale
  para una llamada sin token o con un token desconocido, y el tráfico
  autorizado sigue sin errores.

## Predicción (escrita antes de ejecutar)

- **Fecha:** 2026-12-20.
- El arnés se probó antes con una sola ronda en una carpeta temporal, para
  comprobar que funciona; esa ejecución no forma parte de la evidencia, pero
  sí ha informado las predicciones 1 a 5 y la cota de latencia de la 6
  (mediana de 0,3 ms en esa ronda).

1. **Todo se rechaza.** De los 1 200 intentos (20 rondas de 60), 1 200
   reciben `PERMISSION_DENIED` en el campo `error` de la respuesta; ninguno se
   acepta y ninguno acaba en un fallo del canal. El interceptor autentica y
   autoriza antes de que la llamada llegue al servicio, y ni `Produce` ni
   `CreateTopic` están en la tabla del rol `consumer`; sin token, o con uno
   que no está en el archivo, no hay principal.
2. **El estado no cambia.** El high watermark de cada partición acaba en 30:
   los 10 registros de partida más los 20 del productor autorizado, ninguno
   de los atacantes. Ningún nodo tiene un tema `intruso-*`.
3. **Un evento por intento, en el nodo que lo recibió.** Cada nodo anota 240
   eventos `denied` (12 por ronda), y en total 400 por cada motivo: `rol
   insuficiente` (el consumidor), `sin credenciales` y `token desconocido`.
4. **Sin secretos.** Ninguna línea de log de los cinco nodos y ninguna
   respuesta contienen un token ni su SHA-256: la auditoría anota el
   principal, el rol, la operación, el motivo y el origen, nunca la
   credencial.
5. **El tráfico autorizado no se ve afectado:** las 60 escrituras del
   productor durante el ataque terminan bien.
6. **Rechazar es barato.** La decisión se toma en el interceptor, sin tocar
   disco ni red entre nodos: mediana por debajo de 1 ms, percentil 99 por
   debajo de 5 ms y ninguna por encima de 20 ms (el margen es por la
   planificación de WSL).

## Configuración y procedimiento

- **Entorno:** una máquina (16 CPU), WSL2, cinco procesos en `127.0.0.1`,
  datos en ext4, sin `-race`.
- **Configuración:** [`config.yaml`](config.yaml).
- **Disparador:** llamadas gRPC directas con cada credencial, en cada nodo.
- **Comando de reproducción:** el de `config.yaml`.

## Evidencia

- `runs.ndjson`: una línea por ronda, con los códigos recibidos y la latencia
  de cada rechazo.
- `summary.json`: totales, latencias, high watermark esperado y observado,
  temas intrusos, eventos de auditoría por nodo y por motivo, y líneas o
  respuestas con secretos.

## Resultado

- **Resultado observado** (`summary.json`):

  | Medida | Predicho | Observado |
  |---|---|---|
  | Intentos rechazados con `PERMISSION_DENIED` | 1 200 de 1 200 | 1 200 de 1 200 |
  | Aceptados / fallos del canal | 0 / 0 | 0 / 0 |
  | High watermark por partición | 30, 30, 30 | 30, 30, 30 |
  | Temas `intruso-*` en algún nodo | 0 | 0 |
  | Eventos `denied` por nodo | 240 en cada uno | 240 en cada uno (n1 a n5) |
  | Por motivo | 400 / 400 / 400 | `rol insuficiente` 400, `sin credenciales` 400, `token desconocido` 400 |
  | Líneas de log o respuestas con un token o su hash | 0 | 0 y 0 |
  | Escrituras autorizadas durante el ataque | 60 bien | 60 bien, 0 fallidas |
  | Latencia de un rechazo | mediana < 1 ms, p99 < 5 ms, máx. < 20 ms | mediana 0,26 ms, p95 0,48 ms, p99 0,91 ms, máx. 2,95 ms |

- **Propiedades:** `I-09` `verified`. Las 1 200 operaciones sin permiso se
  rechazaron antes de llegar al servicio, el estado protegido (registros de
  las particiones y metadatos de los temas) no cambió en ningún nodo, y cada
  intento dejó un evento de auditoría sin secretos en el nodo que lo recibió.
- **Diferencias con la predicción:** ninguna. La latencia quedó dentro de las
  cotas, más cerca de la mediana de la ronda de prueba (0,3 ms) que del
  margen previsto para WSL.

## Conclusión e incertidumbre

- **Conclusión:** con la autenticación activa, un cliente con un token válido
  pero de otro rol, sin token o con un token inventado no puede escribir ni
  crear temas en ningún nodo, y lo que intenta queda registrado. Rechazar
  cuesta menos de 1 ms en el 99 % de los casos y no afecta al tráfico
  autorizado que llega a la vez.
- **Límites:**
  - una sola máquina, con los nodos en `127.0.0.1`;
  - el experimento usa los tokens a través del canal gRPC; no comprueba qué ve
    alguien que observe la red, donde los tokens viajan en claro (TLS está
    fuera del modelo, `docs/confianza.md`);
  - solo `Produce` y `CreateTopic`, las dos operaciones de F20; la tabla de
    permisos completa la cubren las pruebas de `internal/auth`;
  - la repetición de una petición autorizada capturada (F21) es otro
    escenario y depende de la identidad de productor.
- **Incertidumbre restante:** la latencia de un rechazo con mucha carga
  concurrente no se ha medido; aquí las llamadas eran secuenciales.
- **Acciones:** ninguna derivada. La comprobación 10 de `contracttest/` llevará
  las mismas reglas a la suite del contrato.
