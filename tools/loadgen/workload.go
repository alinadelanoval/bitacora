package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/tools/history"
)

// Workload es una definición de carga versionada en workloads/.
type Workload struct {
	Name              string `json:"name"`
	Description       string `json:"description"`
	Topic             string `json:"topic"`
	Partitions        int32  `json:"partitions"`
	ReplicationFactor int32  `json:"replication_factor"`
	Acks              string `json:"acks"`
	Concurrency       int    `json:"concurrency"`
	DurationS         int    `json:"duration_s"`
	MaxWrites         int    `json:"max_writes"` // 0: sin límite, solo duración
	TimeoutMs         int32  `json:"timeout_ms"`
	ProbeIntervalMs   int    `json:"probe_interval_ms"` // 0: sin lector probe
	ProbeWindow       int64  `json:"probe_window"`      // offsets ya leídos que cada pasada vuelve a leer
	// ValueBytes es el tamaño del valor de cada registro: el id completado con
	// relleno; 0, solo el id.
	ValueBytes int `json:"value_bytes,omitempty"`
	// BatchRecords son los registros que cada escritor envía en cada petición,
	// en un solo lote; 0 o 1, uno.
	BatchRecords int `json:"batch_records,omitempty"`
	// Idempotent: los escritores publican con el productor idempotente de
	// pkg/client, que reintenta un lote de resultado desconocido con la misma
	// secuencia. Sin él, nadie reintenta.
	Idempotent bool `json:"idempotent,omitempty"`
	// Consumers son los miembros de un grupo que leen el tema durante la carga
	// y anotan lo que asignan, leen y confirman; 0, ninguno.
	Consumers     int    `json:"consumers,omitempty"`
	ConsumerGroup string `json:"consumer_group,omitempty"` // por defecto, loadgen-<topic>
	// ConsumerCrashEveryS hace caer al primer consumidor cada tantos segundos,
	// como si su proceso muriera: no confirma ni sale del grupo, y en su lugar
	// entra otro con un identificador nuevo; 0, nunca.
	ConsumerCrashEveryS int `json:"consumer_crash_every_s,omitempty"`
	// ChurnMs hace entrar y salir a los consumidores: cada ChurnMs sale uno, por
	// turno, y vuelve ChurnMs después. 0: no salen hasta el final.
	ChurnMs int `json:"churn_ms,omitempty"`
}

// LoadWorkload lee una definición y rechaza campos desconocidos.
func LoadWorkload(path string) (Workload, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Workload{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var w Workload
	if err := dec.Decode(&w); err != nil {
		return Workload{}, fmt.Errorf("%s: %w", path, err)
	}
	return w, nil
}

// Validate comprueba que la carga se puede ejecutar.
func (w Workload) Validate() error {
	switch {
	case w.Topic == "":
		return fmt.Errorf("falta topic")
	case w.Partitions < 1 || w.ReplicationFactor < 1:
		return fmt.Errorf("partitions y replication_factor deben ser positivos")
	case w.Concurrency < 1:
		return fmt.Errorf("concurrency debe ser positiva")
	case w.DurationS <= 0 && w.MaxWrites <= 0:
		return fmt.Errorf("hace falta duration_s o max_writes")
	case w.TimeoutMs <= 0:
		return fmt.Errorf("timeout_ms debe ser positivo")
	case w.ValueBytes < 0 || w.BatchRecords < 0:
		return fmt.Errorf("value_bytes y batch_records no pueden ser negativos")
	case w.BatchRecords > 1 && w.Idempotent:
		return fmt.Errorf("batch_records no se combina con idempotent: ese productor forma sus propios lotes")
	case w.ProbeIntervalMs < 0 || (w.ProbeIntervalMs > 0 && w.ProbeWindow < 1):
		return fmt.Errorf("probe_interval_ms necesita probe_window positivo")
	case w.Consumers < 0:
		return fmt.Errorf("consumers no puede ser negativo")
	case w.ConsumerCrashEveryS < 0 || (w.ConsumerCrashEveryS > 0 && w.Consumers < 1):
		return fmt.Errorf("consumer_crash_every_s necesita al menos un consumidor")
	case w.ChurnMs < 0 || (w.ChurnMs > 0 && w.Consumers < 2):
		return fmt.Errorf("churn_ms necesita al menos dos consumidores")
	case w.ChurnMs > 0 && w.ConsumerCrashEveryS > 0:
		return fmt.Errorf("churn_ms y consumer_crash_every_s no se combinan")
	}
	if _, err := acksProto(w.Acks); err != nil {
		return err
	}
	return nil
}

// padding completa el valor de un registro. No aparece en ningún id.
const padding = "."

// value es el valor del registro id, con ValueBytes bytes si el id cabe.
func (w Workload) value(id string) []byte {
	return []byte(id + strings.Repeat(padding, max(0, w.ValueBytes-len(id))))
}

// readValue es lo que se anota de un valor leído: el id si el relleno está
// completo, y si no, el valor tal cual, para que el Checker vea la diferencia.
func (w Workload) readValue(v []byte) string {
	id := strings.TrimRight(string(v), padding)
	if string(w.value(id)) == string(v) {
		return id
	}
	return string(v)
}

func acksProto(acks string) (pb.Acks, error) {
	switch acks {
	case history.AcksNone:
		return pb.Acks_ACKS_NONE, nil
	case history.AcksLeader:
		return pb.Acks_ACKS_LEADER, nil
	case history.AcksAll:
		return pb.Acks_ACKS_ALL, nil
	}
	return 0, fmt.Errorf("acks desconocido %q (none, leader, all)", acks)
}
