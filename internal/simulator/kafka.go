package simulator

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
)

// Topics of docs/architecture/streaming.md. Path A is incremental, B simulation.
const (
	TopicIncremental = "wwdm.events.incremental.v1"
	TopicSimulation  = "wwdm.events.simulation.v1"
)

// Defaults of KafkaConfig. Together they outlast a restart of a local broker.
const (
	DefaultKafkaAttempts = 8
	DefaultKafkaBackoff  = 250 * time.Millisecond
	DefaultKafkaTimeout  = 10 * time.Second
	maxKafkaBackoff      = 5 * time.Second
	maxKafkaResponse     = 16 << 20
)

// KafkaConfig configures a KafkaSink. Zero values mean the defaults.
type KafkaConfig struct {
	Broker   string        // host:port, required
	Attempts int           // of one record, including the first
	Backoff  time.Duration // before the second attempt, then doubled up to 5 s
	Timeout  time.Duration // of one attempt
	Clock    limiter.Clock // nil means the system clock
}

// KafkaSink publishes one record at a time and waits for acks=all, so the order
// of a key is the order of the calls. A lost acknowledgement leads to a second
// copy with the same event_id: delivery is at least once.
type KafkaSink struct {
	cfg KafkaConfig

	mu          sync.Mutex
	conn        net.Conn // to the leader of topic and partition, nil if none
	topic       string
	partition   int32
	partitions  map[string]int32 // counts pinned by the first metadata
	correlation int32
}

// NewKafkaSink checks the configuration. It does not connect yet.
func NewKafkaSink(cfg KafkaConfig) (*KafkaSink, error) {
	if _, _, err := net.SplitHostPort(cfg.Broker); err != nil {
		return nil, errors.New("broker must be host:port")
	}
	if cfg.Attempts < 0 || cfg.Backoff < 0 || cfg.Timeout < 0 {
		return nil, errors.New("attempts, backoff and timeout must not be negative")
	}
	if cfg.Attempts == 0 {
		cfg.Attempts = DefaultKafkaAttempts
	}
	if cfg.Backoff == 0 {
		cfg.Backoff = DefaultKafkaBackoff
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultKafkaTimeout
	}
	if cfg.Clock == nil {
		cfg.Clock = limiter.System{}
	}
	return &KafkaSink{cfg: cfg, partitions: map[string]int32{}}, nil
}

// kafkaError is an error code of the broker or a violated assumption.
type kafkaError struct {
	message string
	retry   bool
}

func (e kafkaError) Error() string { return e.message }

func brokerError(code int16) error {
	retry := false
	switch code {
	case 2, 3, 5, 6, 7, 8, 9, 13, 19, 20, 56: // the retriable codes of Produce and Metadata
		retry = true
	}
	return kafkaError{fmt.Sprintf("broker error code %d", code), retry}
}

// Publish implements Sink. Every attempt sends the same bytes.
func (k *KafkaSink) Publish(ctx context.Context, r Record) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	value, err := r.Value()
	if err != nil {
		return err
	}
	batch := recordBatch(r, value, k.cfg.Clock.Now().UnixMilli())
	delay := k.cfg.Backoff
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := k.send(ctx, r, batch)
		if err == nil {
			return nil
		}
		k.disconnect()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var known kafkaError
		if attempt >= k.cfg.Attempts || errors.As(err, &known) && !known.retry {
			return fmt.Errorf("publish failed after %d attempts: %w", attempt, err)
		}
		if err := k.cfg.Clock.Sleep(ctx, delay); err != nil {
			return err
		}
		delay = min(delay*2, maxKafkaBackoff)
	}
}

// Close closes the connection. Every acknowledged record is already stored.
func (k *KafkaSink) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.disconnect()
	return nil
}

func (k *KafkaSink) disconnect() {
	if k.conn != nil {
		k.conn.Close()
		k.conn = nil
	}
}

func (k *KafkaSink) send(ctx context.Context, r Record, batch []byte) error {
	ctx, cancel := context.WithTimeout(ctx, k.cfg.Timeout)
	defer cancel()
	if err := k.route(ctx, r); err != nil {
		return err
	}
	body := binary.BigEndian.AppendUint16(nil, 0xffff) // no transactional ID
	body = binary.BigEndian.AppendUint16(body, 0xffff) // acks=all
	body = binary.BigEndian.AppendUint32(body, uint32(k.cfg.Timeout.Milliseconds()))
	body = binary.BigEndian.AppendUint32(body, 1)
	body = appendString(body, k.topic)
	body = binary.BigEndian.AppendUint32(body, 1)
	body = binary.BigEndian.AppendUint32(body, uint32(k.partition))
	body = binary.BigEndian.AppendUint32(body, uint32(len(batch)))
	body = append(body, batch...)
	d, err := k.call(ctx, k.conn, apiProduce, 3, body)
	if err != nil {
		return err
	}
	if d.int32() != 1 || d.string() != k.topic || d.int32() != 1 || d.int32() != k.partition {
		return errors.New("unexpected produce response")
	}
	code := d.int16()
	if d.bad {
		return errors.New("truncated produce response")
	}
	if code != 0 {
		return brokerError(code)
	}
	return nil
}

// route connects to the leader of the partition of the key. The partition count
// must not change during a session, or a key would move to another partition.
func (k *KafkaSink) route(ctx context.Context, r Record) error {
	topic := r.Topic()
	if count := k.partitions[topic]; k.conn != nil && k.topic == topic && k.partition == partitionOf(r.Key, count) {
		return nil
	}
	k.disconnect()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", k.cfg.Broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	d, err := k.call(ctx, conn, apiMetadata, 1, appendString(binary.BigEndian.AppendUint32(nil, 1), topic))
	if err != nil {
		return err
	}
	brokers := map[int32]string{}
	for n := d.int32(); n > 0 && !d.bad; n-- {
		id, host, port := d.int32(), d.string(), d.int32()
		d.string() // rack
		brokers[id] = net.JoinHostPort(host, strconv.Itoa(int(port)))
	}
	d.int32() // controller
	if d.int32() != 1 {
		return errors.New("unexpected metadata response")
	}
	code := d.int16()
	d.string() // topic
	d.take(1)  // is_internal
	if code != 0 && !d.bad {
		return brokerError(code)
	}
	count := d.int32()
	leaders := map[int32]int32{}
	for n := count; n > 0 && !d.bad; n-- {
		d.int16() // the leader below is -1 if there is none
		id, leader := d.int32(), d.int32()
		for list := 0; list < 2; list++ { // replicas, in-sync replicas
			for m := d.int32(); m > 0 && !d.bad; m-- {
				d.int32()
			}
		}
		leaders[id] = leader
	}
	if d.bad || count < 1 {
		return errors.New("truncated metadata response")
	}
	if pinned, ok := k.partitions[topic]; ok && pinned != count {
		return kafkaError{"the partition count changed during the session", false}
	}
	partition := partitionOf(r.Key, count)
	address, ok := brokers[leaders[partition]]
	if !ok {
		return errors.New("the partition has no leader")
	}
	leader, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	k.conn, k.topic, k.partition, k.partitions[topic] = leader, topic, partition, count
	return nil
}

func partitionOf(key string, count int32) int32 {
	if count < 1 {
		return -1
	}
	h := fnv.New32a()
	io.WriteString(h, key) // a hash never fails
	return int32(h.Sum32() % uint32(count))
}

const (
	apiProduce  = 0
	apiMetadata = 3
)

// call sends one request and reads its response, until ctx ends.
func (k *KafkaSink) call(ctx context.Context, conn net.Conn, api, version uint16, body []byte) (*decoder, error) {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	}
	stop := context.AfterFunc(ctx, func() { conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()
	k.correlation++
	message := binary.BigEndian.AppendUint16(make([]byte, 4), api)
	message = binary.BigEndian.AppendUint16(message, version)
	message = binary.BigEndian.AppendUint32(message, uint32(k.correlation))
	message = appendString(message, "wwdm")
	message = append(message, body...)
	binary.BigEndian.PutUint32(message, uint32(len(message)-4))
	if _, err := conn.Write(message); err != nil {
		return nil, err
	}
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n < 4 || n > maxKafkaResponse {
		return nil, errors.New("invalid response size")
	}
	raw := make([]byte, n)
	if _, err := io.ReadFull(conn, raw); err != nil {
		return nil, err
	}
	d := &decoder{raw: raw}
	if d.int32() != k.correlation {
		return nil, errors.New("response to another request")
	}
	return d, nil
}

func appendString(b []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint16(b, uint16(len(s))), s...)
}

// decoder reads big-endian fields. After the end it returns zeros and sets bad.
type decoder struct {
	raw []byte
	bad bool
}

func (d *decoder) take(n int) []byte {
	if d.bad || n > len(d.raw) {
		d.bad = true
		return make([]byte, 8)
	}
	field := d.raw[:n]
	d.raw = d.raw[n:]
	return field
}

func (d *decoder) int16() int16 { return int16(binary.BigEndian.Uint16(d.take(2))) }
func (d *decoder) int32() int32 { return int32(binary.BigEndian.Uint32(d.take(4))) }

// string reads a nullable string, null as empty.
func (d *decoder) string() string {
	n := int(d.int16())
	if n <= 0 || d.bad {
		return ""
	}
	field := d.take(n)
	if d.bad {
		return ""
	}
	return string(field)
}

// recordBatch encodes one record in message format v2.
func recordBatch(r Record, value []byte, millis int64) []byte {
	field := func(b []byte, data string) []byte {
		return append(binary.AppendVarint(b, int64(len(data))), data...)
	}
	record := []byte{0, 0, 0} // attributes, timestamp delta, offset delta
	record = field(record, r.Key)
	record = field(record, string(value))
	record = binary.AppendVarint(record, 2)
	record = field(field(record, "snapshot_id"), r.Headers.SnapshotID)
	record = field(field(record, "revision"), r.Headers.Revision)

	be := binary.BigEndian
	body := be.AppendUint16(nil, 0)              // attributes: no compression
	body = be.AppendUint32(body, 0)              // last offset delta
	body = be.AppendUint64(body, uint64(millis)) // first timestamp
	body = be.AppendUint64(body, uint64(millis)) // last timestamp
	body = be.AppendUint64(body, ^uint64(0))     // no producer ID
	body = be.AppendUint16(body, 0xffff)         // no producer epoch
	body = be.AppendUint32(body, 0xffffffff)     // no sequence
	body = be.AppendUint32(body, 1)              // records
	body = binary.AppendVarint(body, int64(len(record)))
	body = append(body, record...)

	batch := be.AppendUint64(nil, 0)                    // base offset, set by the broker
	batch = be.AppendUint32(batch, uint32(len(body)+9)) // everything after this field
	batch = be.AppendUint32(batch, 0xffffffff)          // leader epoch
	batch = append(batch, 2)                            // magic
	batch = be.AppendUint32(batch, crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)))
	return append(batch, body...)
}
