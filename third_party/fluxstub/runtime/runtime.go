package runtime

import (
	"context"
	"errors"

	"github.com/influxdata/flux/ast"
	"github.com/influxdata/flux/interpreter"
	"github.com/influxdata/flux/values"
)

func EvalAST(context.Context, *ast.Package) ([]interpreter.SideEffect, values.Scope, error) {
	return nil, nil, errors.New("flux disabled in pure-Go tsm1 migrator")
}

func Prelude() any { return nil }
