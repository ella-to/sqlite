package realtime

import (
	"encoding/json"
	"strings"
	"testing"

	"ella.to/sse"
)

func TestEventFrames(t *testing.T) {
	for name, rec := range map[string]string{
		"small":      `{"id":1}`,
		"large":      `{"id":1,"body":"` + strings.Repeat("x", 100<<10) + `"}`,
		"line break": "{\"id\":1,\n\"body\":\"x\"}",
	} {
		t.Run(name, func(t *testing.T) {
			ev := &Event{ID: 42, Table: "msgs", Op: OpInsert, Record: json.RawMessage(rec), TS: 7, Tx: 41}
			ev.encode()
			// a second event must not touch the first one's bytes
			(&Event{ID: 43, Table: "other", Op: OpInsert, Record: json.RawMessage(rec)}).encode()

			want := `{"id":42,"table":"msgs","type":"INSERT","record":` + rec + `,"ts":7,"tx":41}`
			if string(ev.Data) != want {
				t.Fatalf("data = %.200s", ev.Data)
			}
			frame, _ := sse.AppendMessage(nil, []byte("42"), EventChange, []byte(want))
			if string(ev.Frame()) != string(frame) {
				t.Fatalf("frame = %.200s", ev.Frame())
			}
			noID, _ := sse.AppendMessage(nil, nil, EventChange, []byte(want))
			if string(ev.frameWithoutID()) != string(noID) {
				t.Fatalf("frame without id = %.200s", ev.frameWithoutID())
			}
			// appending to the payload must not overwrite the frame
			_ = append(ev.Data, "garbage"...)
			if string(ev.Frame()) != string(frame) {
				t.Fatal("Data shares spare capacity with the frame")
			}
		})
	}
}
