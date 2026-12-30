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
// el siguiente al progreso confirmado del grupo; después lee seguido, sin
// saltarse ninguno ni volver atrás, y no confirma más allá de lo que ha leído.
//
// Ese progreso es un valor exacto o un rango: una confirmación indeterminada, o
// que aún estaba en curso, pudo tener efecto o no.
func checkI06(entries []history.Entry) Property {
	p := Property{ID: "I-06", Name: "Posición de consumo", Anomalies: []Anomaly{}}
	m, keys := byShare(entries)
	resumed, first := 0, 0
	for _, k := range keys {
		es := m[k]
		p.Anomalies = append(p.Anomalies, outOfOrder(k, es)...)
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
	if resumed == 0 && len(p.Anomalies) == 0 {
		p.Status, p.Detail = NotEvaluable, "ningún miembro retoma una partición con progreso confirmado"
		return p
	}
	sortAnomalies(p.Anomalies)
	p.Status = status(p.Anomalies)
	p.Detail = fmt.Sprintf("%d reanudaciones desde un progreso confirmado; %d primeras lecturas sin él", resumed, first)
	return p
}

// outOfOrder devuelve en qué se aparta un miembro de leer seguido mientras tiene
// una partición: una lectura que no es la siguiente a la anterior, o un progreso
// confirmado por delante de lo leído, desde el que otro miembro no leería nunca
// lo que falta. Al recibirla otra vez se empieza de nuevo, porque entre medias
// pudo tenerla otro; antes de su primera lectura no hay con qué comparar.
func outOfOrder(k share, es []history.Entry) []Anomaly {
	var out []Anomaly
	last := map[string]history.Entry{} // miembro → su última lectura desde que recibió la partición
	for _, e := range es {
		if e.Op == history.OpAcquire {
			delete(last, e.Member)
			continue
		}
		prev, read := last[e.Member]
		if e.Op == history.OpRead {
			last[e.Member] = e
		}
		if !read || e.Offset == nil || *e.Offset == *prev.Offset+1 {
			continue
		}
		ahead := *e.Offset > *prev.Offset+1
		a := Anomaly{Topic: k.topic, Partition: k.partition, Offset: e.Offset,
			IDs: []string{k.group, e.Member}, Lines: []int{prev.Line, e.Line}}
		switch {
		case e.Op == history.OpRead:
			a.Kind, a.Detail = "nonmonotonic_read", fmt.Sprintf("leyó el %d después del %d", *e.Offset, *prev.Offset)
			if ahead {
				a.Kind = "skipped_records"
			}
		case ahead && e.Op == history.OpCommit && e.Result != history.ResultFail:
			a.Kind, a.Detail = "commit_ahead", fmt.Sprintf("confirmó %d y solo había leído hasta el %d", *e.Offset, *prev.Offset)
		default:
			continue
		}
		out = append(out, a)
	}
	return out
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

// checkI07: ninguna partición la usan dos miembros a la vez, y mientras es de
// uno, ningún otro la lee ni se acepta su progreso.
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
			case history.OpRead:
				if _, own := owners[e.Member]; own {
					continue
				}
				for _, id := range members(owners) {
					add("foreign_read", owners[id], e, fmt.Sprintf("%s leyó el %d; la partición es de %s", e.Member, *e.Offset, id))
				}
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
// retrocede sin recuperarse.
//
// Una líder que se reinicia y conserva la época vuelve con el valor que tenía
// en disco, hasta 5 s más antiguo, y lo recupera con las peticiones de sus
// seguidoras (ADR-013). El historial no dice quién se reinició: se cuenta, y
// solo es una violación si ninguna muestra posterior alcanza el valor anterior.
// Que no desaparezca lo ya leído lo comprueban I-01 e I-04.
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
	behind, recovered := 0, 0
	pending := map[tp][]Anomaly{} // retrocesos todavía sin recuperar
	above := map[tp]int64{}       // el valor que hay que alcanzar
	for _, e := range marks {
		k := tp{e.Topic, e.Partition}
		r := reign{k, *e.LeaderEpoch}
		if h, ok := highest[r]; ok && *e.HighWatermark < *h.HighWatermark {
			above[k] = max(above[k], *h.HighWatermark)
			pending[k] = append(pending[k], Anomaly{Kind: "hw_regression", Topic: k.topic, Partition: k.partition,
				Offset: e.HighWatermark, Lines: []int{h.Line, e.Line},
				Detail: fmt.Sprintf("en la época %d bajó de %d a %d", r.epoch, *h.HighWatermark, *e.HighWatermark)})
		} else {
			highest[r] = e
		}
		if len(pending[k]) > 0 && *e.HighWatermark >= above[k] {
			recovered++
			delete(pending, k)
			delete(above, k)
		}
		if l, ok := last[k]; ok && *l.LeaderEpoch < r.epoch && *e.HighWatermark < *l.HighWatermark {
			behind++
		}
		if l, ok := last[k]; !ok || *l.LeaderEpoch <= r.epoch {
			last[k] = e
		}
	}
	for _, a := range pending {
		p.Anomalies = append(p.Anomalies, a...)
	}
	sortAnomalies(p.Anomalies)
	p.Status = status(p.Anomalies)
	p.Detail = fmt.Sprintf("%d muestras; %d veces una líder nueva empezó por debajo de la anterior", len(marks), behind)
	if recovered > 0 {
		p.Detail += fmt.Sprintf("; %d veces retrocedió sin cambiar de época y se recuperó", recovered)
	}
	return p
}
