# internal/record

El formato binario de los registros y de los lotes, el mismo en la red y en disco
([contrato, «Formato del lote»](../../docs/contract.md#formato-del-lote),
[ADR-001](../../docs/decisions/ADR-001-formato-de-lote-en-el-contrato.md)).

- `record.go`: un registro, con su clave, su valor y su marca de tiempo.
- `batch.go`: el lote y su cabecera, con CRC-32C, época de líder e identidad de
  productor. `Validate` comprueba un lote sin decodificar sus registros;
  distingue un lote dañado (`ErrCorrupt`) de uno que incumple una regla
  (`ErrInvalid`).
- `testdata/`: lotes de referencia para comprobar que el formato no cambia.
