package value

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestBool(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Bool
	}{
		{
			desc: "value is non-nil and non-bool",
			i:    23,
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullBool(),
		},
		{
			desc: "value is false",
			i:    false,
			want: *NewBool(false),
		},
		{
			desc: "value is true",
			i:    true,
			want: *NewBool(true),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Bool{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.Equal(t, test.want, got)
		})
	}
}

func TestDateTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want DateTime
	}{
		{
			desc: "value is non-nil and non-string",
			i:    23,
			err:  true,
		},
		{
			desc: "value is non-RFC3339Nano",
			i:    "Mon, 02 Jan 2006 15:04:05 -0700",
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullDateTime(),
		},
		{
			desc: "value is RFC3339Nano",
			i:    "2019-08-27T04:14:55.302919Z",
			want: *NewDateTime(timeMustParse(time.RFC3339Nano, "2019-08-27T04:14:55.302919Z")),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := DateTime{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.Equal(t, test.want, got)
		})
	}
}

func TestDynamic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Dynamic
	}{
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullDynamic(),
		},
		{
			desc: "value is string",
			i:    `{"Visualization":null}`,
			want: *NewDynamic([]byte(`{"Visualization":null}`)),
		},
		{
			desc: "value is []byte",
			i:    []byte(`{"Visualization":null}`),
			want: *NewDynamic([]byte(`{"Visualization":null}`)),
		},
		{
			desc: "value is map[string]interface{}",
			i:    map[string]interface{}{"Visualization": nil},
			want: *NewDynamic([]byte(`{"Visualization":null}`)),
		},
		{
			desc: "value is a []interface{}",
			i:    []interface{}{1, "hello", 2.3},
			want: *NewDynamic([]byte(`[1,"hello",2.3]`)),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Dynamic{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

func TestGUID(t *testing.T) {
	t.Parallel()

	goodUUID := uuid.New()
	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want GUID
	}{
		{
			desc: "value is non-nil and non-string",
			i:    23,
			err:  true,
		},
		{
			desc: "value is a string, but not a UUID",
			i:    "hello world",
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullGUID(),
		},
		{
			desc: "value is a UUID",
			i:    goodUUID.String(),
			want: *NewGUID(goodUUID),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := GUID{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

func TestInt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Int
	}{
		{
			desc: "value is non-nil and non-int",
			i:    "hello",
			err:  true,
		},
		{
			desc: "value is json.Number that is a float",
			i:    json.Number("3.2"),
			err:  true,
		},
		{
			desc: "value is greater than int32",
			i:    math.MaxInt32 + 1,
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullInt(),
		},
		{
			desc: "value is int",
			i:    2,
			want: *NewInt(2),
		},
		{
			desc: "value is json.Number",
			i:    json.Number("23"),
			want: *NewInt(23),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Int{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

func TestLong(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Long
	}{
		{
			desc: "value is non-nil and non-int",
			i:    "hello",
			err:  true,
		},
		{
			desc: "value is json.Number that is a float",
			i:    json.Number("3.2"),
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullLong(),
		},
		{
			desc: "value is int",
			i:    2,
			want: *NewLong(2),
		},
		{
			desc: "value is json.Number",
			i:    json.Number("23"),
			want: *NewLong(23),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Long{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

type (
	namedInt32  int32
	namedString string
)

func TestIntConvert(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		val  *Int
		dst  interface{}
		err  bool
		want interface{}
	}{
		{desc: "string is rejected", val: NewInt(42), dst: new(string), err: true},
		{desc: "int8 overflow is rejected", val: NewInt(128), dst: new(int8), err: true},
		{desc: "negative to uint is rejected", val: NewInt(-1), dst: new(uint), err: true},
		{desc: "int8 minimum fits", val: NewInt(-128), dst: new(int8), want: int8(-128)},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			dst := reflect.ValueOf(test.dst).Elem()
			err := test.val.Convert(dst)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, test.want, dst.Interface())
		})
	}
}

func TestLongConvert(t *testing.T) {
	t.Parallel()

	old := "old"

	tests := []struct {
		desc string
		val  *Long
		dst  interface{}
		err  bool
		want interface{}
	}{
		{desc: "string is rejected", val: NewLong(65), dst: new(string), err: true},
		{desc: "named string is rejected", val: NewLong(65), dst: new(namedString), err: true},
		{desc: "int32 overflow is rejected", val: NewLong(math.MaxInt32 + 1), dst: new(int32), err: true},
		{desc: "int32 underflow is rejected", val: NewLong(math.MinInt32 - 1), dst: new(int32), err: true},
		{desc: "named int32 overflow is rejected", val: NewLong(math.MaxInt32 + 1), dst: new(namedInt32), err: true},
		{desc: "negative to uint64 is rejected", val: NewLong(-1), dst: new(uint64), err: true},
		{desc: "uint32 overflow is rejected", val: NewLong(math.MaxUint32 + 1), dst: new(uint32), err: true},
		{desc: "int32 minimum fits", val: NewLong(math.MinInt32), dst: new(int32), want: int32(math.MinInt32)},
		{desc: "named int32 maximum fits", val: NewLong(math.MaxInt32), dst: new(namedInt32), want: namedInt32(math.MaxInt32)},
		{desc: "int64 maximum fits in uint64", val: NewLong(math.MaxInt64), dst: new(uint64), want: uint64(math.MaxInt64)},
		{desc: "interface receives int64", val: NewLong(65), dst: new(interface{}), want: int64(65)},
		{desc: "null resets to the zero value", val: NewNullLong(), dst: &old, want: ""},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			dst := reflect.ValueOf(test.dst).Elem()
			err := test.val.Convert(dst)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, test.want, dst.Interface())
		})
	}
}

func TestReal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Real
	}{
		{
			desc: "value is non-nil and non-float64",
			i:    "hello",
			err:  true,
		},
		{
			desc: "value is json.Number that is an int, which will convert to a float64",
			i:    json.Number("3"),
			want: *NewReal(3.0),
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullReal(),
		},
		{
			desc: "value is float64",
			i:    2.3,
			want: *NewReal(2.3),
		},
		{
			desc: "value is json.Number",
			i:    json.Number("23.2"),
			want: *NewReal(23.2),
		},
		{
			desc: "value is float string",
			i:    "23.22",
			want: *NewReal(23.22),
		},
		{
			desc: "value is NaN string",
			i:    "NaN",
			want: *NewReal(math.NaN()),
		},
		{
			desc: "value is +Inf string",
			i:    "Infinity",
			want: *NewReal(math.Inf(1)),
		},
		{
			desc: "value is -Inf string",
			i:    "-Infinity",
			want: *NewReal(math.Inf(-1)),
		},
		{
			desc: "value is +Inf",
			i:    math.Inf(1),
			want: *NewReal(math.Inf(1)),
		},
		{
			desc: "value is -Inf",
			i:    math.Inf(-1),
			want: *NewReal(math.Inf(-1)),
		},
		{
			desc: "value is NaN",
			i:    math.NaN(),
			want: *NewReal(math.NaN()),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Real{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			if test.want.value != nil && math.IsNaN(*test.want.value) {
				assert.True(t, math.IsNaN(*got.value))
			} else {
				assert.EqualValues(t, test.want, got)
			}

		})
	}
}

func TestString(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want String
	}{
		{
			desc: "value is non-nil and non-string",
			i:    23,
			err:  true,
		},
		{
			desc: "value is empty",
			i:    "",
			want: *NewString(""),
		},
		{
			desc: "value is string",
			i:    "hello world",
			want: *NewString("hello world"),
		},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := String{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

func TestTimespanUnmarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Timespan
	}{
		{
			desc: "value is non-nil and non-string",
			i:    23,
			err:  true,
		},
		{
			desc: "value is nil",
			i:    nil,
			want: *NewNullTimespan(),
		},
		{
			desc: "value is string, but doesn't represent a time",
			i:    "hello world",
			err:  true,
		},
		{
			desc: "value is string, but doesn't split right",
			i:    "00:00",
			err:  true,
		},
		{i: "00:00:00", want: *NewTimespan(time.Duration(0))},
		{i: "00:00:03", want: *NewTimespan(3 * time.Second)},
		{i: "00:04:03", want: *NewTimespan(4*time.Minute + 3*time.Second)},
		{i: "02:04:03", want: *NewTimespan(2*time.Hour + 4*time.Minute + 3*time.Second)},
		{i: "00:00:00.099", want: *NewTimespan(99 * time.Millisecond)},
		{i: "02:04:03.0123", want: *NewTimespan(2*time.Hour + 4*time.Minute + 3*time.Second + 12300*time.Microsecond)},
		{i: "01.00:00:00", want: *NewTimespan(24 * time.Hour)},
		{i: "02.04:05:07", want: *NewTimespan(2*24*time.Hour + 4*time.Hour + 5*time.Minute + 7*time.Second)},
		{i: "-01.00:00:00", want: *NewTimespan(-24 * time.Hour)},
		{i: "-02.04:05:07", want: *NewTimespan(time.Duration(-1) * (2*24*time.Hour + 4*time.Hour + 5*time.Minute + 7*time.Second))},
		{i: "00.00:00.00:00.000", want: *NewTimespan(time.Duration(0))},
		{i: "02.04:05:07.789", want: *NewTimespan(2*24*time.Hour + 4*time.Hour + 5*time.Minute + 7*time.Second + 789*time.Millisecond)},
		{i: "03.00:00:00.111", want: *NewTimespan(3*24*time.Hour + 111*time.Millisecond)},
		{i: "03.00:00:00.111", want: *NewTimespan(3*24*time.Hour + 111*time.Millisecond)},
		{i: "364.23:59:59.9999999", want: *NewTimespan(364*day + 23*time.Hour + 59*time.Minute + 59*time.Second + 9999999*100*time.Nanosecond)},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Timespan{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			assert.EqualValues(t, test.want, got)
		})
	}
}

func TestTimespanMarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		timespan *Timespan
		expected string
	}{
		{expected: "00:00:00", timespan: nil},
		{expected: "00:00:00", timespan: NewTimespan(0)},
		{expected: "00:00:00", timespan: &Timespan{newPointerValue[time.Duration](nil)}},
		{expected: "00:00:00", timespan: NewTimespan(-1 * time.Nanosecond)},
		{expected: "00:00:00", timespan: NewTimespan(-10 * time.Nanosecond)},
		{expected: "00:00:00", timespan: NewTimespan(1 * time.Nanosecond)},
		{expected: "00:00:00", timespan: NewTimespan(10 * time.Nanosecond)},
		{expected: "-00:00:01", timespan: NewTimespan(-1 * time.Second)},
		{expected: "-1.00:00:00", timespan: NewTimespan(-1 * day)},
		{expected: "1.00:00:00", timespan: NewTimespan(1 * day)},
		{expected: "12.00:00:00", timespan: NewTimespan(12 * day)},
		{expected: "123.00:00:00", timespan: NewTimespan(123 * day)},
		{expected: "1.00:00:01", timespan: NewTimespan(1*day + time.Second)},
		{expected: "00:00:00.0010000", timespan: NewTimespan(1 * time.Millisecond)},
		{expected: "00:00:00.0000001", timespan: NewTimespan(1 * tick)},
		{expected: "-00:00:00.0000001", timespan: NewTimespan(-1 * tick)},
		{expected: "23:59:59.9999999", timespan: NewTimespan(day - tick)},
		{expected: "-23:59:59.9999999", timespan: NewTimespan(-day + tick)},
		{expected: "00:00:30", timespan: NewTimespan(30 * time.Second)},
		{expected: "3.17:25:30.5000000", timespan: NewTimespan(3*day + 17*time.Hour + 25*time.Minute + 30*time.Second + 500*time.Millisecond)},
	}

	for i, test := range tests {
		test := test // capture
		t.Run(fmt.Sprintf("%d", i), func(t *testing.T) {
			assert.EqualValues(t, test.expected, test.timespan.Marshal())
		})
	}
}

func TestDecimal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		desc string
		i    interface{}
		err  bool
		want Decimal
	}{
		{
			desc: "cannot be a non string",
			i:    3.0,
			err:  true,
		},
		{desc: "Conversion of '1',", i: "1", want: *DecimalFromString("1")},
		{desc: "Conversion of '.1',", i: ".1", want: *DecimalFromString(".1")},
		{desc: "Conversion of '1.',", i: "1.", want: *DecimalFromString("1.")},
		{desc: "Conversion of '0.1',", i: "0.1", want: *DecimalFromString("0.1")},
		{desc: "Conversion of '3.07',", i: "3.07", want: *DecimalFromString("3.07")},
	}

	for _, test := range tests {
		test := test // capture
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()
			got := Decimal{}
			err := got.Unmarshal(test.i)

			if test.err {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.EqualValues(t, test.want, got)
		})
	}
}

func timeMustParse(layout string, p string) time.Time {
	t, err := time.Parse(layout, p)
	if err != nil {
		panic(err)
	}
	return t
}
