# internal/assign

Reparto de las réplicas de un tema nuevo entre los nodos disponibles.

- `assign.go`: `Replicas`, un anillo determinista. Con los nodos ordenados,
  la partición `p` recibe `nodes[(start + p + i) % n]` para
  `i = 0 … rf-1`. La primera réplica es la líder, de modo que las líderes de
  particiones consecutivas caen en nodos consecutivos y ningún nodo lidera
  más de una partición por encima de otro. `start` desplaza el anillo para
  que temas distintos no empiecen siempre en el mismo nodo.
- El factor de replicación debe estar entre 1 y el número de nodos: dos
  réplicas de una partición no pueden compartir nodo.

El reparto se calcula una vez, en el controlador, y viaja ya resuelto en el
comando `CreateTopic`: la máquina de estados no lo recalcula, así que cambiar
la regla no altera los temas creados antes.
