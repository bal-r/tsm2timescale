package astutil

import (
	"errors"

	"github.com/influxdata/flux/ast"
)

func Format(*ast.File) (string, error) {
	return "", errors.New("flux disabled in pure-Go tsm1 migrator")
}
