/*
Package value holds Kusto data value representations. All types implement Kusto,
which provides access to the native value through GetValue().

# Kusto Value

A value.Kusto can hold types that represent Kusto Scalar types that define column data.
We represent that with an interface:

	type Kusto interface

This interface can hold the following values:

	value.Bool
	value.Int
	value.Long
	value.Real
	value.Decimal
	value.String
	value.Dynamic
	value.DateTime
	value.Timespan

For pointer-backed types, a nil Ptr() result indicates a null value.
The Kusto string type does not support null values; String stores a Go string
to match this Kusto behavior.
Unmarshalling nil into String produces the empty string ("").

Each provides at minimum the following methods:

	.GetValue() - Returns the underlying Go value.
	.String() - Returns the string representation of the value.
	.Unmarshal() - Unmarshals the value into a standard Go type.

The Unmarshal() is for internal use, it should not be needed by an end user. Use .GetValue() or table.Row.ToStruct() instead.
*/
package value

import (
	"fmt"
	"github.com/Azure/azure-kusto-go/azkustodata/errors"
	"github.com/Azure/azure-kusto-go/azkustodata/types"
	"reflect"
)

type pointerValue[T any] struct {
	value *T
}

func newPointerValue[T any](v *T) pointerValue[T] {
	return pointerValue[T]{value: v}
}

func (p *pointerValue[T]) String() string {
	if p.value == nil {
		return ""
	}
	return fmt.Sprintf("%v", *p.value)
}

func (p *pointerValue[T]) GetValue() interface{} {
	return p.value
}

func (p *pointerValue[T]) Ptr() *T {
	return p.value
}

func convertError(expected interface{}, actual interface{}) error {
	if ref, ok := actual.(reflect.Value); ok {
		return errors.ES(errors.OpTableAccess, errors.KWrongColumnType, "column with type '%T' had value that was %v", expected, ref.Type())
	}
	return errors.ES(errors.OpTableAccess, errors.KWrongColumnType, "column with type '%T' had value that was %T", expected, actual)
}

func parseError(expected interface{}, actual interface{}, err error) error {
	return errors.ES(errors.OpTableAccess, errors.KFailedToParse, "column with type '%T' had value %s which did not parse: %s", expected, actual, err)
}

func (p *pointerValue[T]) Unmarshal(i interface{}) error {
	if i == nil {
		p.value = nil
		return nil
	}

	v, ok := i.(T)
	if !ok {
		return convertError(p, i)
	}

	p.value = &v
	return nil
}

func TryConvert[T any](holder interface{}, p *pointerValue[T], v reflect.Value) bool {
	t := v.Type()

	if holder == nil || p.value == nil {
		v.Set(reflect.Zero(t))
		return true
	}

	if src := reflect.ValueOf(*p.value); src.Type().ConvertibleTo(t) {
		if changesInteger(src, v) {
			return false
		}
		v.Set(src.Convert(t))
		return true
	}

	if reflect.TypeOf(p.value).ConvertibleTo(t) {
		v.Set(reflect.ValueOf(p.value).Convert(t))
		return true
	}

	if reflect.TypeOf(holder).ConvertibleTo(t) {
		v.Set(reflect.ValueOf(holder).Convert(t))
		return true
	}

	if reflect.TypeOf(&holder).ConvertibleTo(t) {
		v.Set(reflect.ValueOf(&holder).Convert(t))
		return true
	}

	return false
}

// changesInteger reports whether storing the integer src in a string or integer dst would change its value. reflect
// allows these conversions: an integer becomes a string holding one code point, and loses its high bits or its sign
// in a narrower or unsigned type. Float destinations are not checked and may round large values.
func changesInteger(src, dst reflect.Value) bool {
	if !src.CanInt() {
		return false
	}
	switch {
	case dst.Kind() == reflect.String:
		return true
	case dst.CanInt():
		return dst.OverflowInt(src.Int())
	case dst.CanUint():
		return src.Int() < 0 || dst.OverflowUint(uint64(src.Int()))
	}
	return false
}

func Convert[T any](holder interface{}, p *pointerValue[T], v reflect.Value) error {
	if !TryConvert[T](holder, p, v) {
		return convertError(holder, v)
	}

	return nil
}

// Kusto represents a Kusto value.
type Kusto interface {
	fmt.Stringer
	Convert(v reflect.Value) error
	GetValue() interface{}
	GetType() types.Column
	Unmarshal(interface{}) error
}

func Default(t types.Column) Kusto {
	switch t {
	case types.Bool:
		return NewNullBool()
	case types.Int:
		return NewNullInt()
	case types.Long:
		return NewNullLong()
	case types.Real:
		return NewNullReal()
	case types.Decimal:
		return NewNullDecimal()
	case types.String:
		return NewString("")
	case types.Dynamic:
		return NewNullDynamic()
	case types.DateTime:
		return NewNullDateTime()
	case types.Timespan:
		return NewNullTimespan()
	case types.GUID:
		return NewNullGUID()
	default:
		return nil
	}
}

// Values is a list of Kusto values, usually an ordered row.
type Values []Kusto
