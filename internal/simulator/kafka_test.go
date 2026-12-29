package simulator

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
)

// kafkaRecord is what fakeBroker stored.
type kafkaRecord struct {
	topic, key, value string
	partition         int32
	headers           map[string]string
}

// fakeBroker speaks Metadata v1 and Produce v3 for one connection at a time.
type fakeBroker struct {
	listener net.Listener

	mu         sync.Mutex
	partitions int32
	drop       int   // stores this many records without an answer
	code       int16 // answer of every produce request
	records    []kafkaRecord
	wrong      string
}

func newBroker(t *testing.T) *fakeBroker {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBroker{listener: listener, partitions: 3}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go b.serve(conn)
		}
	}()
	return b
}

func (b *fakeBroker) serve(conn net.Conn) {
	defer conn.Close()
	for {
		var size [4]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		raw := make([]byte, binary.BigEndian.Uint32(size[:]))
		if _, err := io.ReadFull(conn, raw); err != nil {
			return
		}
		d := &decoder{raw: raw}
		api, version, correlation := d.int16(), d.int16(), d.int32()
		d.string() // client ID
		body := b.answer(api, version, d)
		if body == nil {
			return
		}
		be := binary.BigEndian
		answer := be.AppendUint32(nil, uint32(len(body)+4))
		answer = be.AppendUint32(answer, uint32(correlation))
		if _, err := conn.Write(append(answer, body...)); err != nil {
			return
		}
	}
}

func (b *fakeBroker) answer(api, version int16, d *decoder) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	be := binary.BigEndian
	int32s := func(out []byte, values ...int32) []byte {
		for _, v := range values {
			out = be.AppendUint32(out, uint32(v))
		}
		return out
	}
	switch {
	case api == apiMetadata && version == 1:
		d.int32()
		topic := d.string()
		address := b.listener.Addr().(*net.TCPAddr)
		out := int32s(nil, 1, 7)
		out = appendString(out, address.IP.String())
		out = int32s(out, int32(address.Port))
		out = be.AppendUint16(out, 0xffff) // rack
		out = int32s(out, 7, 1)
		out = be.AppendUint16(out, 0)
		out = append(appendString(out, topic), 0)
		out = int32s(out, b.partitions)
		for i := int32(0); i < b.partitions; i++ {
			out = be.AppendUint16(out, 0)
			out = int32s(out, i, 7, 1, 7, 1, 7)
		}
		return out
	case api == apiProduce && version == 3:
		d.string() // transactional ID
		if d.int16() != -1 {
			b.wrong = "acks is not all"
		}
		d.int32() // timeout
		d.int32()
		topic := d.string()
		d.int32()
		partition := d.int32()
		record, ok := decodeBatch(d.take(int(d.int32())))
		if !ok || d.bad {
			b.wrong = "invalid record batch"
			return nil
		}
		record.topic, record.partition = topic, partition
		if b.code == 0 {
			b.records = append(b.records, record)
		}
		if b.drop > 0 {
			b.drop--
			return nil
		}
		out := appendString(int32s(nil, 1), topic)
		out = int32s(out, 1, partition)
		out = be.AppendUint16(out, uint16(b.code))
		return append(out, make([]byte, 8+8+4)...)
	}
	b.wrong = "unexpected request"
	return nil
}

// decodeBatch reads a batch with one record and checks its length and CRC.
func decodeBatch(raw []byte) (r kafkaRecord, ok bool) {
	const header = 61
	if len(raw) < header || int(binary.BigEndian.Uint32(raw[8:])) != len(raw)-12 || raw[16] != 2 ||
		binary.BigEndian.Uint32(raw[17:]) != crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)) ||
		binary.BigEndian.Uint32(raw[57:]) != 1 {
		return r, false
	}
	in := bytes.NewReader(raw[header:])
	number := func() int64 {
		n, err := binary.ReadVarint(in)
		if err != nil {
			return -1
		}
		return n
	}
	text := func() string {
		n := number()
		if n < 0 || n > int64(in.Len()) {
			return ""
		}
		field := make([]byte, n)
		io.ReadFull(in, field)
		return string(field)
	}
	if number() != int64(in.Len()) {
		return r, false
	}
	in.ReadByte() // attributes
	number()      // timestamp delta
	number()      // offset delta
	r.key, r.value, r.headers = text(), text(), map[string]string{}
	for n := number(); n > 0; n-- {
		name := text()
		r.headers[name] = text()
	}
	return r, in.Len() == 0
}

func (b *fakeBroker) stored(t *testing.T) []kafkaRecord {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wrong != "" {
		t.Fatal(b.wrong)
	}
	return append([]kafkaRecord{}, b.records...)
}

func kafkaSink(t *testing.T, b *fakeBroker, attempts int) *KafkaSink {
	t.Helper()
	sink, err := NewKafkaSink(KafkaConfig{
		Broker: b.listener.Addr().String(), Attempts: attempts, Backoff: time.Second,
		Timeout: 5 * time.Second, Clock: &fakeClock{now: epoch},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sink.Close() })
	return sink
}

func TestKafkaRecords(t *testing.T) {
	broker := newBroker(t)
	in := load(t, f008)
	report, err := Run(context.Background(), in, kafkaSink(t, broker, 1), Options{Speed: 5, Clock: &fakeClock{now: epoch}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishNew(context.Background(), in, kafkaSink(t, broker, 1), Options{Clock: &fakeClock{now: epoch}}); err != nil {
		t.Fatal(err)
	}
	records := broker.stored(t)
	if len(records) != 10 {
		t.Fatalf("%d records, want 10", len(records))
	}
	keys := []string{`["` + report.SimulationID + `","steam","m1"]`, `[null,"steam","m1"]`}
	for i, r := range records {
		path := i / 5
		if want := []string{TopicSimulation, TopicIncremental}[path]; r.topic != want || r.key != keys[path] {
			t.Errorf("record %d: topic %s, key %s", i, r.topic, r.key)
		}
		if r.partition != records[path*5].partition || r.partition != partitionOf(r.key, 3) {
			t.Errorf("record %d is in partition %d", i, r.partition)
		}
		want := map[string]string{"snapshot_id": in.Manifest().SnapshotID, "revision": in.Manifest().Matches[0].Revision()}
		if !reflect.DeepEqual(r.headers, want) {
			t.Errorf("record %d: headers %v", i, r.headers)
		}
	}

	// Path A differs in three fields, which are present and null.
	var a, b map[string]any
	if json.Unmarshal([]byte(records[5].value), &a) != nil || json.Unmarshal([]byte(records[0].value), &b) != nil {
		t.Fatal("a value is not JSON")
	}
	if len(a) != 14 || len(b) != 14 {
		t.Errorf("%d and %d fields, want 14", len(a), len(b))
	}
	for _, name := range []string{"simulation_id", "simulation_time", "playback_speed"} {
		if value, ok := a[name]; !ok || value != nil || b[name] == nil {
			t.Errorf("%s = %v on path A, %v on path B", name, value, b[name])
		}
	}
	if a["event_id"] != b["event_id"] || a["event_index"] != b["event_index"] {
		t.Error("the paths disagree about the event")
	}
	if !strings.Contains(records[9].value, `"simulation_id":null`) || !strings.Contains(records[9].value, ControlStreamComplete) {
		t.Errorf("last control = %s", records[9].value)
	}
}

func TestKafkaRetryKeepsTheRecord(t *testing.T) {
	broker := newBroker(t)
	broker.drop = 2 // stored, but the acknowledgement is lost
	report, err := Run(context.Background(), load(t, f008), kafkaSink(t, broker, 3), Options{Speed: 5, Clock: &fakeClock{now: epoch}})
	if err != nil || report.SentCount != 3 {
		t.Fatalf("report = %+v, err = %v", report, err)
	}
	records := broker.stored(t)
	if len(records) != 7 || !reflect.DeepEqual(records[0], records[1]) || !reflect.DeepEqual(records[0], records[2]) {
		t.Errorf("%d records, the first three must be equal", len(records))
	}
}

func TestKafkaFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     int16
		attempts string
	}{
		{"retries are limited", 7, "after 3 attempts"},
		{"a permanent error is not retried", 10, "after 1 attempts"},
	} {
		broker := newBroker(t)
		broker.code = tc.code
		report, err := Run(context.Background(), load(t, f008), kafkaSink(t, broker, 3), Options{Speed: 5, Clock: &fakeClock{now: epoch}})
		if err == nil || !strings.Contains(err.Error(), tc.attempts) {
			t.Errorf("%s: err = %v", tc.name, err)
		}
		if report.Status != StatusFailed || report.SentCount != 0 || report.FailedEventIndex == nil || *report.FailedEventIndex != 1 {
			t.Errorf("%s: report = %+v", tc.name, report)
		}
	}

	broker := newBroker(t)
	sink := kafkaSink(t, broker, 3)
	record := Record{Key: "k", Envelope: &Envelope{Payload: json.RawMessage(`{}`)}}
	if err := sink.Publish(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	broker.mu.Lock()
	broker.partitions = 4
	broker.mu.Unlock()
	sink.disconnect()
	if err := sink.Publish(context.Background(), record); err == nil || !strings.Contains(err.Error(), "partition count") {
		t.Errorf("another partition count: err = %v", err)
	}
	if _, err := NewKafkaSink(KafkaConfig{Broker: "localhost"}); err == nil {
		t.Error("a broker without port was accepted")
	}
}

// gateSink acknowledges a record for each value in open, and fails when it is
// closed.
type gateSink struct {
	open    chan struct{}
	started chan int64
	records []Record
}

func (s *gateSink) Publish(ctx context.Context, r Record) error {
	if r.Envelope != nil {
		s.started <- r.Envelope.EventIndex
		if _, ok := <-s.open; !ok {
			return errSink
		}
	}
	s.records = append(s.records, r)
	return nil
}

// countingClock counts the events that were read, one Sleep each.
type countingClock struct {
	limiter.System
	read chan struct{}
}

func (c countingClock) Sleep(ctx context.Context, _ time.Duration) error {
	c.read <- struct{}{}
	return ctx.Err()
}

func TestQueueIsBounded(t *testing.T) {
	telemetry, _ := seededTelemetry(9)
	in := load(t, telemetry)
	start := func() (*gateSink, countingClock, chan Report, chan error) {
		sink := &gateSink{open: make(chan struct{}, 200), started: make(chan int64, 200)}
		clock := countingClock{read: make(chan struct{}, 200)}
		reports, errs := make(chan Report, 1), make(chan error, 1)
		go func() {
			report, err := PublishNew(context.Background(), in, sink, Options{Clock: clock, QueueSize: 4})
			reports <- report
			errs <- err
		}()
		<-sink.started
		for i := 0; i < 4; i++ {
			<-clock.read
		}
		select { // nothing is acknowledged, so a fifth event must not be read
		case <-clock.read:
			t.Error("the queue holds more than 4 events")
		case <-time.After(50 * time.Millisecond):
		}
		return sink, clock, reports, errs
	}

	sink, _, reports, errs := start()
	for i := 0; i < 200; i++ {
		sink.open <- struct{}{}
	}
	report, err := <-reports, <-errs
	if err != nil || report.SentCount != 200 || report.MaxQueued != 4 || len(sink.records) != 202 {
		t.Fatalf("report = %+v, err = %v, %d records", report, err, len(sink.records))
	}
	direct := newSink()
	want, err := PublishNew(context.Background(), in, direct, Options{Clock: direct.clock})
	if err != nil || want.EventIDSHA256 != report.EventIDSHA256 {
		t.Errorf("the queue changed the order, err = %v", err)
	}

	sink, _, reports, errs = start()
	sink.open <- struct{}{}
	close(sink.open) // one acknowledgement, then a failure
	report, err = <-reports, <-errs
	if !errors.Is(err, errSink) || report.Reason != ReasonSink || report.SentCount != 1 || len(sink.records) != 1 ||
		report.FailedEventIndex == nil || *report.FailedEventIndex != in.timeline.Events[1].Index {
		t.Errorf("report = %+v, err = %v, %d records", report, err, len(sink.records))
	}

	if _, err := PublishNew(context.Background(), in, sink, Options{QueueSize: -1}); err == nil {
		t.Error("a negative queue size was accepted")
	}
}
