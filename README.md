# Bitácora

Bitácora es el proyecto P13 de Sistemas Distribuidos: un log de eventos
particionado y replicado con grupos de consumidores. El comportamiento externo
se prototipa primero con Ray y después se implementa de forma nativa en Go.
La fase final verifica las garantías mediante fallos, cargas y evidencia
reproducible.

Este repositorio organiza el trabajo de las tres fases académicas. No implica
compatibilidad con el protocolo de Apache Kafka. Las garantías concretas se
consideran acordadas solo cuando están documentadas en el contrato y cubiertas
por pruebas.

## Entorno local

El entorno de referencia es Linux, con Go 1.26.x para las fases nativas y
Python 3.11 o superior para el prototipo Ray. La CI fija Go 1.26.10 y Python
3.11; utilizad esas mismas versiones para reproducir sus resultados. También
se necesitan GNU Make y Buf 1.75.0 para los comandos del proyecto.

El repositorio guarda los historiales completos de los experimentos. Para
probar el sistema no hacen falta, y sin ellos se descarga en unos segundos:

```sh
git clone --filter=blob:none --no-checkout https://github.com/alinadelanoval/bitacora.git
cd bitacora
git sparse-checkout set --no-cone '/*' '!/evidence/**/runs/'
git checkout main
```

Desde la raíz del repositorio, instalad las dependencias Python fijadas:

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --require-hashes -r requirements.lock
```

Instalad Buf 1.75.0 con `make buf-install`, añadid `$(go env GOPATH)/bin` al
`PATH` y generad los stubs gRPC, que no se versionan:

```sh
make buf-install
export PATH="$PATH:$(go env GOPATH)/bin"
make proto       # valida el contrato y genera los stubs en gen/
```

`make proto` no usa ningún servicio remoto: Buf ejecuta en local, con
`go tool`, los generadores `protoc-gen-go` y `protoc-gen-go-grpc`, en las
versiones que fija `go.mod`. Con las dependencias ya descargadas (`go mod
download` y el entorno de Python), la generación, la compilación y las pruebas
funcionan sin red.

La generación de código y el prototipo requieren Linux (en Windows, WSL); el
código Go también compila en Windows y macOS.

## Cómo ejecutar el prototipo (Fase 1)

Todo se lanza desde la raíz del repositorio, con el entorno virtual activado.

**Comprobarlo todo** (lo mismo que la CI):

```sh
make verify      # compilación, go vet, pruebas Go con -race y pruebas del prototipo (~7–10 min)
make contract    # arranca el gateway en un puerto libre y le pasa la suite contracttest/ (~1 min)
```

**Arrancarlo a mano.** El gateway arranca un nodo Ray local con tres nodos
lógicos (`n1`, `n2`, `n3`) y atiende el contrato `bitacora.v1` por gRPC. Escribe
`listening 127.0.0.1:9091` cuando está listo y se apaga, con su nodo Ray, con
Ctrl+C:

```sh
python -m prototype.gateway --listen 127.0.0.1:9091
```

En otra terminal, cualquier cliente del contrato puede usarlo. Por ejemplo, una
carga de escritura de 10 s, su verificación y la suite de contrato:

```sh
go run ./tools/loadgen -endpoint 127.0.0.1:9091 -workload tools/loadgen/workloads/w5.json \
    -history history.ndjson -duration 10
go run ./tools/checker -history history.ndjson
BITACORA_ENDPOINTS=127.0.0.1:9091 BITACORA_PROFILE=basic go test -count=1 ./contracttest/...
```

**Repetir un experimento** de `evidence/phase-1-ray/` (cada ejecución arranca su
propio gateway y su nodo Ray, y deja la evidencia en la carpeta indicada):

```sh
python scripts/experiments/leader_loss.py --out evidence/local/EXP-002/prueba --acks all --kill-after 10
```

**Configuración**, por variables de entorno del gateway:

| Variable | Por defecto | Qué controla |
|---|---|---|
| `BITACORA_DATA_DIR` | `data/ray/` | Carpeta de los archivos de réplicas, metadatos y grupos. Borrarla con el gateway parado empieza de cero |
| `BITACORA_FSYNC` | `0` | `1` hace `fsync` tras cada lote |
| `BITACORA_REPLICATION_TIMEOUT_MS` | `2000` | Cuánto espera la líder a una seguidora antes de sacarla del ISR |
| `BITACORA_REPLICA_TASK_RETRIES` | `0` | `max_task_retries` de las réplicas; distinto de 0 solo para medir sus efectos (EXP-003) |

## Cómo ejecutar la versión Go (Fases 2 y 3)

No necesita Ray ni Python para funcionar; los scripts que la arrancan sí usan
Python 3. **Para probarla a mano,** en tres terminales:

```sh
./bit up            # cinco nodos y el tema «pedidos»
./bit read          # terminal 2: muestra lo que llega
./bit write         # terminal 3: cada línea es un mensaje
./bit kill leader   # terminal 1: mata a la líder y todo sigue
./bit load          # miles de escrituras y el veredicto de cada garantía
./bit help          # el resto de las órdenes
```

Todas funcionan sin opciones y casi todas las admiten: `./bit load 60 --writers 8
--partitions 6 --acks leader`. `./bit help load` las explica.

Las [pruebas manuales](docs/pruebas-manuales.md) guían paso a paso por los
fallos, con lo que debe verse en cada uno. `./bit` es una capa sobre el clúster
local y la CLI; sin ella, lo mismo se hace así:

```sh
make cluster                                   # cinco procesos bitacorad, con autenticación
export BITACORA_TOKEN=$(cat data/dev/cluster/auth/admin.token)
go run ./cmd/bitacora topics create pedidos --partitions 3 --replication-factor 4 --addr 127.0.0.1:9101
go run ./cmd/bitacora topics describe pedidos --addr 127.0.0.1:9101
make stop
```

La [CLI](cmd/bitacora/README.md) y el [clúster local](scripts/dev/README.md) tienen
su propia guía.

**Comprobarla:**

```sh
make contract-native        # la suite del contrato contra cinco nodos, perfil básico
make contract-native-auth   # lo mismo con autenticación, perfil completo
go test ./tests/faults      # caídas, pausas y cortes de red con procesos reales (~4 min)
```

**Repetir un experimento,** por ejemplo la caída simultánea de la líder y una
seguidora (cerca de un minuto). El veredicto queda en `checker.txt`:

```sh
go run ./scripts/experiments/scenario \
  -scenario scripts/experiments/scenarios/dos-fallos-lider-y-seguidora.txt \
  -workload tools/loadgen/workloads/w5-rf4.json -out evidence/local/prueba
```

## Fases y entregas

| Fase | Peso | Resultado esperado | Entrega | Estado |
|---|---:|---|---|---|
| 1. Prototipo con Ray | 15 % | Prototipo funcional, contrato, arquitectura, mapa real de dependencias, pruebas de conformidad y experimento inicial | Implementación con Ray: 1/12/2026 | Cerrada; contrato congelado en `contract-v1.0` ([entrega](docs/phase-1-ray/README.md)) |
| 2. Rediseño nativo en Go | 50 % | Mismo contrato observable sin Ray como dependencia de ejecución; decisiones justificadas y pruebas | Informe de arquitectura sin Ray: 1/1/2027 | Implementada; supera la suite del contrato en los dos perfiles ([informe](docs/informe/README.md)) |
| 3. Verificación y defensa | 35 % | Campaña reproducible, comparación Ray/Go, análisis de garantías e informe/defensa | Examen final, según el calendario oficial | Campaña y comparación hechas ([resultados](docs/informe/anexos/a-campana.md)); falta la defensa |

Las fechas y la forma de entrega oficiales están en la
[metodología del proyecto](https://matcom.github.io/distributed-systems-2026/projects/methodology/).

## Estructura

```text
proto/bitacora/v1/         Contrato de red versionado
prototype/                 Prototipo Python/Ray de Fase 1
cmd/bitacorad/              Servidor nativo Go
cmd/bitacora/               CLI del proyecto
internal/{record,storage,
  replica,raft,metadata,
  controller,assign,group,
  coordinator,auth,server}/  Componentes internos Go
pkg/client/                 Cliente Go
contracttest/               Contrato común contra Ray y Go
tests/{integration,faults}/  Pruebas de sistema con procesos reales
tools/{checker,loadgen}/      Verificación de propiedades y generación de carga
scripts/                    Automatización local
docs/                       Requisitos, contrato, arquitectura, Fase 1 y decisiones
evidence/                   Un directorio por experimento: registro y datos
```

Los directorios de implementación incluyen README que describen la
responsabilidad de cada componente.

## Documentos clave

- **[Informe de arquitectura](docs/informe/README.md): por dónde empezar**
- [Requisitos y trazabilidad](docs/requirements.md)
- [Contrato observable](docs/contract.md)
- [Arquitectura nativa y protocolo interno](docs/architecture.md)
- [Fase 1: entrega, qué se hizo y dónde está cada artefacto](docs/phase-1-ray/README.md)
- [Fase 1: diagrama y mapa de dependencias de Ray](docs/phase-1-ray/dependencies.md)
- [Fase 1: puerta de salida](docs/phase-1-ray/exit-gate.md)
- [Registro de decisiones y ADR](docs/decisions/README.md)
- [Plantilla de experimento](docs/experiments/TEMPLATE.md)
- [Evidencia de experimentos](evidence/README.md)
- [Checker: propiedades y anomalías](tools/checker/README.md)
- [Uso de IA](AI_USE.yaml)

## Ciclo de trabajo

```text
Requisito → propiedad (I-xx) → decisión (ADR) → Issue → prueba → PR revisado → experimento
```

No es necesario cerrar todo el diseño ni crear el backlog completo antes de
programar. Antes de empezar cada Issue, identificad sus requisitos, criterios
de aceptación, prueba prevista y decisiones o dependencias que la bloquean.
Refinad el trabajo con lo aprendido en cada fase; mantened los IDs `BIT-*`
existentes en lugar de crear un segundo backlog.

Cada PR debe enlazar el Issue y los requisitos relacionados, mostrar las
pruebas ejecutadas y recibir revisión cruzada. Actualizad contrato o ADR si
cambia una regla acordada. Si el cambio investiga un fallo o una carga, guardad
un experimento en `evidence/<fase>/EXP-NNN-…/`, con la predicción escrita antes
de ejecutar.

## Scaffold del repositorio

Los directorios internos separan las responsabilidades de almacenamiento,
replicación, consenso, metadatos, grupos, autenticación y servidor, y sus README
describen cada componente. La API y su comportamiento deben mantenerse
alineados con los requisitos, el contrato y las pruebas.
