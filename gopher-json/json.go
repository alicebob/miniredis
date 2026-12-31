package json

import (
	"encoding/json"
	"errors"
	"math"

	"github.com/yuin/gopher-lua"
)

// Preload adds json to the given Lua state's package.preload table. After it
// has been preloaded, it can be loaded using require:
//
//	local json = require("json")
func Preload(L *lua.LState) {
	L.PreloadModule("json", Loader)
}

// Loader is the module loader function.
func Loader(L *lua.LState) int {
	t := L.NewTable()
	L.SetFuncs(t, api)
	t.RawSetString("null", null(L))
	L.Push(t)
	return 1
}

var api = map[string]lua.LGFunction{
	"decode": apiDecode,
	"encode": apiEncode,
}

// nullValue marks the userdata which is the Lua value for a JSON null.
type nullValue struct{}

// null returns the Lua value for a JSON null. It can't be nil, since setting a
// table field to nil removes the field. Every Lua state has its own.
func null(L *lua.LState) lua.LValue {
	const key = "cjson.null"
	if v := L.G.Registry.RawGetString(key); v != lua.LNil {
		return v
	}
	ud := L.NewUserData()
	ud.Value = nullValue{}
	L.G.Registry.RawSetString(key, ud)
	return ud
}

func apiDecode(L *lua.LState) int {
	if L.GetTop() != 1 {
		L.Error(lua.LString("bad argument #1 to decode"), 1)
		return 0
	}
	str := L.CheckString(1)

	value, err := Decode(L, []byte(str))
	if err != nil {
		L.Push(lua.LNil)
		L.Push(lua.LString(err.Error()))
		return 2
	}
	L.Push(value)
	return 1
}

func apiEncode(L *lua.LState) int {
	if L.GetTop() != 1 {
		L.Error(lua.LString("bad argument #1 to encode"), 1)
		return 0
	}
	value := L.CheckAny(1)

	data, err := Encode(value)
	if err != nil {
		L.Push(lua.LNil)
		L.Push(lua.LString(err.Error()))
		return 2
	}
	L.Push(lua.LString(string(data)))
	return 1
}

var (
	errNested      = errors.New("cannot encode recursively nested tables to JSON")
	errSparseArray = errors.New("cannot encode sparse array")
	errInvalidKeys = errors.New("cannot encode invalid key types")
)

type invalidTypeError lua.LValueType

func (i invalidTypeError) Error() string {
	return `cannot encode ` + lua.LValueType(i).String() + ` to JSON`
}

// Encode returns the JSON encoding of value.
func Encode(value lua.LValue) ([]byte, error) {
	return json.Marshal(jsonValue{
		LValue:  value,
		visited: make(map[*lua.LTable]bool),
	})
}

type jsonValue struct {
	lua.LValue
	visited map[*lua.LTable]bool
}

func (j jsonValue) MarshalJSON() (data []byte, err error) {
	switch converted := j.LValue.(type) {
	case lua.LBool:
		data, err = json.Marshal(bool(converted))
	case lua.LNumber:
		data, err = json.Marshal(float64(converted))
	case *lua.LNilType:
		data = []byte(`null`)
	case *lua.LUserData:
		if _, ok := converted.Value.(nullValue); !ok {
			return nil, invalidTypeError(converted.Type())
		}
		data = []byte(`null`)
	case lua.LString:
		data, err = json.Marshal(string(converted))
	case *lua.LTable:
		if j.visited[converted] {
			return nil, errNested
		}
		j.visited[converted] = true
		defer delete(j.visited, converted)

		n, err := arrayLen(converted)
		if err != nil {
			return nil, err
		}
		if n > 0 {
			arr := make([]jsonValue, n)
			for i := range arr {
				arr[i] = jsonValue{converted.RawGetInt(i + 1), j.visited}
			}
			return json.Marshal(arr)
		}

		obj := make(map[string]jsonValue)
		for key, value := converted.Next(lua.LNil); key != lua.LNil; key, value = converted.Next(key) {
			if key.Type() != lua.LTString && key.Type() != lua.LTNumber {
				return nil, errInvalidKeys
			}
			obj[key.String()] = jsonValue{value, j.visited}
		}
		return json.Marshal(obj)
	default:
		err = invalidTypeError(j.LValue.Type())
	}
	return
}

// arrayLen is the length of the array if the table is one, and 0 if it's an
// object. These are the rules of the cjson in Redis: an array only has indexes
// as keys, it can have some holes, and an empty table is an object.
func arrayLen(t *lua.LTable) (int, error) {
	var last, count lua.LNumber
	for key, _ := t.Next(lua.LNil); key != lua.LNil; key, _ = t.Next(key) {
		n, ok := key.(lua.LNumber)
		if !ok || n < 1 || n != lua.LNumber(math.Floor(float64(n))) {
			return 0, nil
		}
		if n > last {
			last = n
		}
		count++
	}
	if last > 10 && last > count*2 {
		return 0, errSparseArray
	}
	return int(last), nil
}

// Decode converts the JSON encoded data to Lua values.
func Decode(L *lua.LState, data []byte) (lua.LValue, error) {
	var value interface{}
	err := json.Unmarshal(data, &value)
	if err != nil {
		return nil, err
	}
	return DecodeValue(L, value), nil
}

// DecodeValue converts the value to a Lua value.
//
// This function only converts values that the encoding/json package decodes to.
// All other values will return lua.LNil.
func DecodeValue(L *lua.LState, value interface{}) lua.LValue {
	switch converted := value.(type) {
	case bool:
		return lua.LBool(converted)
	case float64:
		return lua.LNumber(converted)
	case string:
		return lua.LString(converted)
	case json.Number:
		return lua.LString(converted)
	case []interface{}:
		arr := L.CreateTable(len(converted), 0)
		for _, item := range converted {
			arr.Append(DecodeValue(L, item))
		}
		return arr
	case map[string]interface{}:
		tbl := L.CreateTable(0, len(converted))
		for key, item := range converted {
			tbl.RawSetH(lua.LString(key), DecodeValue(L, item))
		}
		return tbl
	case nil:
		return null(L)
	}

	return lua.LNil
}
