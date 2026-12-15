package protocol

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestSharedWireFixtures(t *testing.T) {
	for name, value := range map[string]any{
		"init": &InitPayload{}, "manifest": &SnapshotManifest{},
		"process": &ProcessInfo{}, "process_logs": &ProcessLogsResponse{},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(value); err != nil {
				t.Fatal(err)
			}
			if mf, ok := value.(*SnapshotManifest); ok {
				if err := mf.ValidateCheckpoint(); err != nil {
					t.Fatal(err)
				}
			}
			encoded, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			parse := func(data []byte) any {
				decoder := json.NewDecoder(bytes.NewReader(data))
				decoder.UseNumber()
				var v any
				if err := decoder.Decode(&v); err != nil {
					t.Fatal(err)
				}
				return v
			}
			if !reflect.DeepEqual(parse(raw), parse(encoded)) {
				t.Fatalf("wire representation changed: %s", encoded)
			}
		})
	}
}
