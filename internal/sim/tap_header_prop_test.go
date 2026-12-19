package sim

import (
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"pgregory.net/rapid"
)

// TestMessageTypeBinaryHeaderProp: a message whose body carries no type takes it from the FIRST
// ce_type/ce-type header, wherever it sits among other headers, as its short type; other headers never
// supply one, and with none of the two it is "?".
func TestMessageTypeBinaryHeaderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var hdrs []kafkago.Header
		want := ""
		for i := range rapid.IntRange(0, 5).Draw(t, "headers") {
			key := rapid.SampledFrom([]string{"ce_type", "ce-type", "ce_source", "x-dlq-source", "CE_TYPE", "type"}).Draw(t, "key")
			val := rapid.SampledFrom([]string{"warehouse.inventory.StockReceived", "PackageManifested", "a.b.TaskCompleted"}).Draw(t, "value") + string(rune('A'+i))
			hdrs = append(hdrs, kafkago.Header{Key: key, Value: []byte(val)})
			if want == "" && (key == "ce_type" || key == "ce-type") {
				want = val[strings.LastIndex(val, ".")+1:]
			}
		}
		if want == "" {
			want = "?"
		}
		body := rapid.SampledFrom([]string{`{}`, `{"data":{}}`, `not json`, ``}).Draw(t, "body")
		if got := messageType(kafkago.Message{Value: []byte(body), Headers: hdrs}); got != want {
			t.Fatalf("messageType(%q, %v) = %q, want %q", body, hdrs, got, want)
		}
	})
}

// TestNewClientTimesOutAfterFifteenSeconds: the simulators' documented request timeout, and a client built
// without statistics still records (it gets its own).
func TestNewClientTimesOutAfterFifteenSeconds(t *testing.T) {
	c := NewClient(map[string]string{}, nil)
	if c.HTTP.Timeout != 15*time.Second || c.Stats == nil {
		t.Fatalf("NewClient: timeout %s, stats %v; want 15s and its own statistics", c.HTTP.Timeout, c.Stats)
	}
}
