# Clúster de pruebas

Arranca nodos `bitacorad` reales en `127.0.0.1` y les provoca fallos. Lo usan
las pruebas de [`faults/`](../faults/README.md) y los experimentos; no depende
de `testing`.

| Operación | Qué hace |
|---|---|
| `Build` | Compila `bitacorad`, con o sin el detector de carreras |
| `Start` | Arranca los nodos, cada uno con su carpeta, sus puertos y su registro. Los puertos se eligen fuera del rango efímero del sistema (`ports.go`), para que ni los intermediarios de `Network` ni las conexiones salientes de los nodos ocupen el de un nodo que aún no ha arrancado |
| `Kill` | `SIGKILL`: el proceso no llega a cerrar nada |
| `Stop`, `Cont` | `SIGSTOP` y `SIGCONT`: conserva su memoria y sus conexiones, pero no hace nada |
| `Restart` | Lo relanza sobre su carpeta; puede cambiar argumentos |

## Fallos de red

Con `Config.Network`, cada nodo llama a los demás a través de un intermediario
TCP propio de ese par, y un cliente puede tener los suyos con `Net.Dialer`. El
par tiene orden: `Net.Link("n1", "n2")` lleva las llamadas de n1 a n2 y sus
respuestas, y las llamadas de n2 a n1 van por otro.

| Operación | Qué hace |
|---|---|
| `Partition(a, b)` | Corta en los dos sentidos toda comunicación entre los dos grupos |
| `Link.Cut` | Retiene lo enviado sin cerrar las conexiones: los extremos ven silencio, no un error |
| `Link.Delay` | Retrasa cada envío, en los dos sentidos |
| `Link.DropResponses` | La petición llega y se ejecuta; la respuesta se pierde |
| `Heal` | Quita todo lo anterior. Lo retenido llega; las conexiones a las que se les descartó algo se cierran |

No reproduce la pérdida de paquetes sueltos: TCP la oculta con retransmisiones y
solo se nota como retraso.

## Escenarios

`ParseScenario` lee una lista de pasos y `Scenario.Run` los ejecuta sobre el
clúster, anotando cada uno con su hora. Los papeles, como `leader`, se resuelven
al llegar a su paso, preguntando a los nodos con un `Watcher`. El formato está en
[`scripts/experiments`](../../scripts/experiments/README.md#pasos).
