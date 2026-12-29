package main

import (
	"flag"
	"fmt"
	"io"
	"strconv"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// parseFlags lee los flags de una orden y rechaza lo que sobre. El paquete flag
// deja de leer en el primer argumento que no es un flag: sin esta comprobación,
// «--to-earliest 5 --dry-run» ignoraría --dry-run y cambiaría la posición.
func parseFlags(fs *flag.FlagSet, args []string, stderr io.Writer) bool {
	if fs.Parse(args) != nil {
		return false // fs ya ha escrito el motivo
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "sobra el argumento %q\n%s\n", fs.Arg(0), usage)
		return false
	}
	return true
}

// int32Value es un flag entero de 32 bits con un mínimo. Un valor fuera de
// rango es un error: convertirlo a int32 lo cambiaría por otro número.
type int32Value struct {
	n   int32
	min int32
}

func (v *int32Value) String() string { return strconv.Itoa(int(v.n)) }

func (v *int32Value) Set(s string) error {
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || int32(n) < v.min {
		return fmt.Errorf("se esperaba un entero de %d a %d", v.min, int32(1<<31-1))
	}
	v.n = int32(n)
	return nil
}

// int32Flag añade a fs un flag entero de 32 bits que no admite menos de min. El
// valor por defecto puede ser menor, para saber que no se ha dado.
func int32Flag(fs *flag.FlagSet, name string, def, min int32, help string) *int32 {
	v := &int32Value{n: def, min: min}
	fs.Var(v, name, help)
	return &v.n
}

// unknownOutcome indica si, tras err, no se sabe si la orden tuvo efecto: no
// llegó respuesta, o la respuesta es que venció el plazo del servidor.
func unknownOutcome(err error) bool {
	code := client.Code(err)
	return err != nil && (code == pb.ErrorCode_ERROR_CODE_NONE || code == pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT)
}
