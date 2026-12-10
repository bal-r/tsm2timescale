package ast

import "errors"

type Package struct{}
type File struct{}

func Check(*Package) int      { return 1 }
func GetError(*Package) error { return errors.New("flux disabled in pure-Go tsm1 migrator") }
