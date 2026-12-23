package main

import (
	"fmt"
	"sort"

	"github.com/alinadelanoval/bitacora/tools/history"
)

// share es una partición vista por un grupo.
type share struct {
	group string
	tp
}

// began devuelve cuándo se envió la petición de e. Lo que ocurre entre ese
// instante y ElapsedUs no se puede ordenar respecto a su efecto.
func began(e history.Entry) int64 { return e.ElapsedUs - e.LatencyUs }

// byShare agrupa los eventos de grupo por partición, en el orden en que
// terminaron. Con el mismo instante se conserva el orden del historial.
func byShare(entries []history.Entry) (map[share][]history.Entry, []share) {
	m := map[share][]history.Entry{}
	for _, e := range entries {
		if e.Group != "" {
			k := share{e.Group, tp{e.Topic, e.Partition}}
			m[k] = append(m[k], e)
		}
	}
	keys := make([]share, 0, len(m))
	for k, es := range m {
		keys = append(keys, k)
		sort.SliceStable(es, func(i, j int) bool { return es[i].ElapsedUs < es[j].ElapsedUs })
	}
	sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })
	return m, keys
}

// checkI06: el primer registro que lee un miembro tras recibir una partición es
// el siguiente al progreso confirmado del grupo.
//
// Ese progreso es un valor exacto o un rango: una confirmación indeterminada, o
// que aún estaba en curso, pudo tener efecto o no.
func checkI06(entries []history.Entry) Property {
	p := Property{ID: "I-06", Name: "Posición de consumo", Anomalies: []Anomaly{}}
	m, keys := byShare(entries)
	resumed, first := 0, 0
	for _, k := range keys {
		es := m[k]
		for i, a := range es {
			if a.Op != history.OpAcquire {
				continue
			}
			r, ok := firstRead(es[i+1:], a.Member)
			if !ok {
				continue
			}
			low, high, source := committedBefore(es, a, r)
			if high < 0 {
				first++ // sin progreso, el cliente aplica su política inicial
				continue
			}
			resumed++
			kind := ""
			switch got := *r.Offset; {
			case got < low:
				kind = "position_lost"
			case got > high:
				kind = "silent_reset"
			default:
				continue
			}
			want := fmt.Sprint(high)
			if low != high {
				want = fmt.Sprintf("entre %d y %d", max(low, 0), high)
			}
			p.Anomalies = append(p.Anomalies, Anomaly{Kind: kind, Topic: k.topic, Partition: k.partition,
				Offset: r.Offset, IDs: []string{k.group, a.Member}, Lines: append(source, a.Line, r.Line),
				Detail: fmt.Sprintf("empezó a leer en %d; el progreso del grupo era %s", *r.Offset, want)})
		}
	}
	if resumed == 0 {
		p.Status, p.Detail = NotEvaluable, "ningún miembro retoma una partición con progreso confirmado"
		return p
	}
	sortAnomalies(p.Anomalies)
	p.Status = status(p.Anomalies)
	p.Detail = fmt.Sprintf("%d reanudaciones desde un progreso confirmado; %d primeras lecturas sin él", resumed, first)
	return p
}

// firstRead devuelve la primera lectura de member en es, antes de que deje la
// partición.
func firstRead(es []history.Entry, member string) (history.Entry, bool) {
	for _, e := range es {
		if e.Member != member {
			continue
		}
		switch e.Op {
		case history.OpRead:
			return e, true
		case history.OpRelease:
			return e, false
		}
	}
	return history.Entry{}, false
}

// committedBefore devuelve entre qué valores podía estar el progreso del grupo
// cuando se hizo la lectura r, posterior a la adquisición a, y las líneas de que
// sale; high es -1 si no podía haber ninguno. low solo cuenta lo que se sabe
// guardado antes de a.
func committedBefore(es []history.Entry, a, r history.Entry) (low, high int64, source []int) {
	low, high = -1, -1
	for _, e := range es {
		if e.Op != history.OpCommit && e.Op != history.OpReset || e.Result == history.ResultFail || began(e) > r.ElapsedUs {
			continue
		}
		known := e.Result == history.ResultOK && e.ElapsedUs <= a.ElapsedUs
		next := *e.Offset
		switch {
		case e.Op == history.OpReset && known:
			low, high, source = next, next, []int{e.Line} // sustituye a todo lo anterior
		case e.Op == history.OpReset:
			low, high, source = min(low, next), max(high, next), append(source, e.Line)
		case next > high || known && next > low:
			high, source = max(high, next), append(source, e.Line)
			if known {
				low = max(low, next)
			}
		}
	}
	return low, high, source
}

// checkI07: ninguna partición la usan dos miembros a la vez, y no se acepta el
// progreso de un miembro mientras la partición es de otro.
func checkI07(entries []history.Entry) Property {
	p := Property{ID: "I-07", Name: "Propiedad de consumo", Anomalies: []Anomaly{}}
	m, keys := byShare(entries)
	periods := 0
	for _, k := range keys {
		add := func(kind string, a, b history.Entry, detail string) {
			p.Anomalies = append(p.Anomalies, Anomaly{Kind: kind, Topic: k.topic, Partition: k.partition,
				IDs: []string{a.Member, b.Member}, Lines: []int{a.Line, b.Line}, Detail: detail})
		}
		owners := map[string]history.Entry{} // miembro → su adquisición vigente
		for _, e := range m[k] {
			switch e.Op {
			case history.OpAcquire:
				periods++
				for _, id := range members(owners) {
					if id != e.Member {
						o := owners[id]
						add("dual_owner", o, e, fmt.Sprintf("%s (época %d) la recibe a los %d µs; %s (época %d) la tiene desde los %d µs",
							e.Member, e.MemberEpoch, e.ElapsedUs, id, o.MemberEpoch, o.ElapsedUs))
					}
				}
				owners[e.Member] = e
			case history.OpRelease:
				delete(owners, e.Member)
			case history.OpCommit:
				if _, own := owners[e.Member]; own || e.Result != history.ResultOK {
					continue
				}
				for _, id := range members(owners) {
					if o := owners[id]; began(e) > o.ElapsedUs {
						add("stale_commit", o, e, fmt.Sprintf("se aceptó el progreso %d de %s; la partición es de %s", *e.Offset, e.Member, id))
					}
				}
			}
		}
	}
	if periods == 0 {
		p.Status, p.Detail = NotEvaluable, "el historial no dice qué miembro usa cada partición"
		return p
	}
	sortAnomalies(p.Anomalies)
	p.Status = status(p.Anomalies)
	p.Detail = fmt.Sprintf("%d periodos de uso en %d particiones de grupo", periods, len(keys))
	return p
}

func members(owners map[string]history.Entry) []string {
	ids := make([]string, 0, len(owners))
	for id := range owners {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// checkAI04: mientras una partición tiene la misma líder, su high watermark no
// retrocede.
//
// Una líder nueva puede declarar al principio un valor menor que el de la
// anterior: conoce el avance con un mensaje de retraso. Se cuenta, pero no es
// una violación.
func checkAI04(entries []history.Entry) Property {
	p := Property{ID: "AI-04", Name: "Límite de visibilidad", Anomalies: []Anomaly{}}
	type reign struct {
		tp
		epoch int32
	}
	marks := []history.Entry{}
	for _, e := range entries {
		if e.Op == history.OpWatermark {
			marks = append(marks, e)
		}
	}
	if len(marks) == 0 {
		p.Status, p.Detail = NotEvaluable, "el historial no tiene muestras del high watermark"
		return p
	}
	sort.SliceStable(marks, func(i, j int) bool { return marks[i].ElapsedUs < marks[j].ElapsedUs })
	highest, last := map[reign]history.Entry{}, map[tp]history.Entry{}
	behind := 0
	for _, e := range marks {
		k := tp{e.Topic, e.Partition}
		r := reign{k, *e.LeaderEpoch}
		if h, ok := highest[r]; ok && *e.HighWatermark < *h.HighWatermark {
			p.Anomalies = append(p.Anomalies, Anomaly{Kind: "hw_regression", Topic: k.topic, Partition: k.partition,
				Offset: e.HighWatermark, Lines: []int{h.Line, e.Line},
				Detail: fmt.Sprintf("en la época %d bajó de %d a %d", r.epoch, *h.HighWatermark, *e.HighWatermark)})
		} else {
			highest[r] = e
		}
		if l, ok := last[k]; ok && *l.LeaderEpoch < r.epoch && *e.HighWatermark < *l.HighWatermark {
			behind++
		}
		if l, ok := last[k]; !ok || *l.LeaderEpoch <= r.epoch {
			last[k] = e
		}
	}
	sortAnomalies(p.Anomalies)
	p.Status = status(p.Anomalies)
	p.Detail = fmt.Sprintf("%d muestras; %d veces una líder nueva empezó por debajo de la anterior", len(marks), behind)
	return p
}
