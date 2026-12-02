# ADR-005: cinco nodos en el grupo de metadatos

- **Estado:** propuesta
- **Fecha:** 2026-12-02
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** AI-06, BIT-03, BIT-40

## Contexto

Un grupo Raft de n nodos sigue funcionando mientras esté disponible una
mayoría, ⌊n/2⌋ + 1, y tolera f = ⌊(n − 1)/2⌋ caídas. El sistema debe seguir
funcionando con dos nodos caídos a la vez.

## Decisión

El grupo de metadatos tiene cinco nodos. La mayoría es de tres, así que
tolera dos caídas simultáneas.

## Alternativas consideradas

- **Tres nodos.** Menos mensajes y menos procesos, pero solo tolera una caída.
- **Cuatro nodos.** La mayoría es de tres, como con cinco, y solo tolera una
  caída: añade un nodo sin ganar tolerancia.
- **Siete nodos.** Tolera tres caídas, más de lo requerido, a cambio de más
  mensajes por elección y por confirmación.

## Consecuencias y límites

- Cada elección y cada confirmación necesitan tres respuestas de cinco.
- Las pruebas y los experimentos del grupo de metadatos usan cinco nodos.
- El número de nodos se fija al arrancar; cambiarlo en marcha exige cambios de
  configuración, fuera de alcance por ahora.

## Verificación

Pruebas de cinco nodos de `internal/raft` y
[EXP-004](../../evidence/phase-2-native/EXP-004-raft-election/record.md); la
caída de dos nodos a la vez se comprobará con el grupo de metadatos completo.

## Trazabilidad

BIT-03 (#20), BIT-40.
