package query

import (
	"math"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustodata/types"
	"github.com/Azure/azure-kusto-go/azkustodata/value"
	"github.com/stretchr/testify/assert"
)

type (
	namedInt32  int32
	namedString string
)

func TestToStructIntegerColumns(t *testing.T) {
	convert := func(columnType types.Column, v value.Kusto, dst any) error {
		columns := Columns{NewColumn(0, "V", columnType)}
		return NewRowFromParts(columns, nil, 0, value.Values{v}).ToStruct(dst)
	}
	long := func(v int64, dst any) error { return convert(types.Long, value.NewLong(v), dst) }

	t.Run("values that would change are rejected", func(t *testing.T) {
		assert.Error(t, long(65, &struct{ V string }{}))
		assert.Error(t, long(65, &struct{ V namedString }{}))
		assert.Error(t, convert(types.Int, value.NewInt(42), &struct{ V string }{}))
		assert.Error(t, long(math.MaxInt32+1, &struct{ V int32 }{}))
		assert.Error(t, long(math.MinInt32-1, &struct{ V int32 }{}))
		assert.Error(t, long(math.MaxInt32+1, &struct{ V namedInt32 }{}))
		assert.Error(t, long(-1, &struct{ V uint64 }{}))
		assert.Error(t, long(math.MaxUint32+1, &struct{ V uint32 }{}))
		assert.Error(t, convert(types.Int, value.NewInt(128), &struct{ V int8 }{}))
		assert.Error(t, convert(types.Int, value.NewInt(-1), &struct{ V uint }{}))
	})

	t.Run("values that fit are stored", func(t *testing.T) {
		var narrow struct{ V int32 }
		assert.NoError(t, long(math.MinInt32, &narrow))
		assert.EqualValues(t, math.MinInt32, narrow.V)

		var named struct{ V namedInt32 }
		assert.NoError(t, long(math.MaxInt32, &named))
		assert.EqualValues(t, math.MaxInt32, named.V)

		var unsigned struct{ V uint64 }
		assert.NoError(t, long(math.MaxInt64, &unsigned))
		assert.EqualValues(t, uint64(math.MaxInt64), unsigned.V)

		var small struct{ V int8 }
		assert.NoError(t, convert(types.Int, value.NewInt(-128), &small))
		assert.EqualValues(t, -128, small.V)

		var anything struct{ V any }
		assert.NoError(t, long(65, &anything))
		assert.Equal(t, any(int64(65)), anything.V)
	})

	t.Run("null stays the zero value", func(t *testing.T) {
		out := struct{ V string }{V: "old"}
		assert.NoError(t, convert(types.Long, value.NewNullLong(), &out))
		assert.Empty(t, out.V)
	})
}
