package driver

import (
	"bytes"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// Compare the model conventions with both codecs used on the wire. No browser
// or Wails installation is needed to exercise the TypeScript driver.
func TestMessagePackWireTypes(t *testing.T) {
	if _, err := os.Stat("../node_modules/@msgpack/msgpack"); err != nil {
		t.Skip("npm ci before wire tests")
	}
	type Base struct {
		Title string `msgpack:"display-name"`
	}
	type Entry struct {
		Base
		Child    *string
		ID       int64
		Data     []byte
		Empty    []int
		Array    [3]byte
		Labels   map[string]*int
		Optional string `msgpack:"optional,omitempty"`
		Ignored  bool   `msgpack:"-"`
		When     time.Time
	}
	original := Entry{Base: Base{"Демо"}, ID: 9007199254740993, Data: []byte{0, 255}, Array: [3]byte{1, 2, 3}, Labels: map[string]*int{"test": nil}, When: time.UnixMilli(1734900000123)}
	raw, err := msgpack.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("node", "--input-type=module", "-e", `
        import {encode,decode} from '@msgpack/msgpack'
        import assert from 'node:assert/strict'
        import {readFileSync} from 'node:fs'
        const options={useBigInt64:true}
        const v=decode(readFileSync(0),options)
        assert.equal(v['display-name'],'Демо')
        assert.equal(v.Child,null)
        assert.equal(v.Empty,null)
        assert.equal(v.ID,9007199254740993n)
        assert.equal(v.When.getTime(),1734900000123)
        assert.ok(v.Array instanceof Uint8Array && v.Array.length===3)
        assert.ok(v.Data instanceof Uint8Array)
        assert.equal(v.Labels.test,null)
        assert.ok(!('optional' in v || 'Ignored' in v))
        process.stdout.write(encode(v,options))
    `)
	cmd.Stdin = bytes.NewReader(raw)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s", err, stderr.String())
	}
	var got Entry
	if err := msgpack.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(original, got) {
		t.Fatalf("roundtrip changed %+v to %+v", original, got)
	}
}
