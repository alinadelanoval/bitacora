# 5. Dos fallos y recuperación

## Por qué se cubre cualquier par de componentes

<!-- Con cinco votantes de Raft y factor de replicación 4, cualquier par de
caídas deja mayoría en los metadatos y dos réplicas en el ISR. Tabla de los
pares agrupados por comportamiento, con lo que observa el cliente y el
experimento que lo respalda. -->

| Par que falla | Por qué se comporta así | Qué observa el cliente | Experimento |
|---|---|---|---|

## Un par representativo, paso a paso

<!-- La operación de la parte 4 durante la caída simultánea de la líder de la
partición y del controlador, y durante la recuperación. -->

## Cómo se comprueba

<!-- Escenarios de scripts/experiments/scenarios/dos-fallos-*.txt, carga y
veredicto del Checker. -->
