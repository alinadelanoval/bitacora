# ADR-015: la copia entre réplicas usa la dirección interna

- **Estado:** propuesta
- **Fecha:** 2026-12-21
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, RNF-08, BIT-60, BIT-94

## Contexto

Cada nodo tiene dos direcciones: la interna (`--raft-addr`), que solo usan los
demás nodos, y la de clientes (`--addr`), que se publica en `GetMetadata`.
`Replication` es un servicio interno según el contrato y la política de
permisos, pero se servía en la dirección de clientes, y cada seguidora copiaba
de la dirección publicada de su líder.

Esto tiene dos consecuencias. Un servicio reservado a los nodos está expuesto a
los clientes y depende solo del token. Y, en las pruebas de fallos, no se puede
cortar la red entre dos nodos: todas las seguidoras y todos los clientes usan la
misma dirección, así que un intermediario no distingue quién llama.

## Decisión

1. `Replication` se sirve solo en la dirección interna, junto a `Raft` y
   `Controller`.
2. Una seguidora encuentra a su líder por su identificador en `--peers`, no por
   la dirección que da la imagen de metadatos.
3. Los servicios internos se registran antes de atender la primera llamada, y
   el servidor interno se detiene antes de cerrar las réplicas.

## Alternativas consideradas

- **Dejarlo en la dirección de clientes:** no hay que cambiar nada, pero las dos
  consecuencias anteriores se mantienen.
- **Una dirección publicada distinta de la de escucha:** permite poner un
  intermediario delante de cada nodo, pero uno solo para todos los que llaman.
- **Una tercera dirección solo para la copia:** separa el tráfico de datos del
  de Raft, a cambio de otro puerto y otra lista de pares.

## Consecuencias y límites

- Un cliente que llame a `ReplicaFetch` en la dirección de clientes recibe
  `UNIMPLEMENTED`, tenga o no token.
- Raft y la copia comparten puerto, pero no conexión: cada uno abre la suya.
- Los nodos de datos son los de `--peers`. Añadir nodos sin reiniciar los demás
  no está soportado, como ya ocurría con el grupo de metadatos (ADR-005).
- Con versiones distintas en el mismo clúster, una seguidora no podría copiar de
  una líder anterior a este cambio. Los nodos se actualizan todos a la vez.

## Verificación

- `TestReplicationProcesses_PublicAddress_DoesNotServeReplicaFetch`.
- `TestReplicationProcesses_FollowersCatchUp_…` y
  `TestReplicationProcesses_WithTokens_…`: las seguidoras copian por la
  dirección interna, sin y con autenticación.

## Trazabilidad

- Código: `cmd/bitacorad/main.go`, `internal/replica/fetcher.go`,
  `internal/replica/local.go`.
- Decisiones relacionadas: ADR-009 (autenticación), ADR-012 (copia por *pull*).
