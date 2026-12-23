package kafka

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

const headerSkipBatch = "batch"

var headerSkipModes = []string{"single", headerSkipBatch}

func TestHeaderSkipDoesNotCommitPastUnfinishedMessage(t *testing.T) {
	for _, mode := range headerSkipModes {
		t.Run(mode, func(t *testing.T) {
			started := make(chan int64, 2)
			ctx, release := context.WithCancel(context.Background())
			defer release()
			consumer, reader := startHeaderSkipConsumer(t, mode, 1, time.Hour, 0,
				func(message *Message) error {
					started <- message.Offset
					<-ctx.Done()
					return nil
				},
				func(messages []*Message) []*Message {
					for _, message := range messages {
						if message.Offset != 100 {
							t.Errorf("PreBatchFn received skipped offset %d", message.Offset)
						}
					}
					return messages
				})

			reader.send(t, headerSkipRecord(100, false))
			if offset := awaitHeaderSkipEvent(t, started, "normal handler"); offset != 100 {
				t.Fatalf("normal handler received offset %d, want 100", offset)
			}
			reader.send(t, headerSkipRecord(101, true))
			// The next fetch can start only after the reader finishes dealing with B.
			select {
			case offsets := <-reader.commits:
				t.Fatalf("committed %v while the earlier handler was blocked", offsets)
			default:
			}

			release()
			reader.expectCommit(t, 100)
			// B is alone in the next group, which the final flush commits.
			if err := consumer.Stop(); err != nil {
				t.Fatal(err)
			}
			reader.expectCommit(t, 101)
			select {
			case offset := <-started:
				t.Fatalf("handler received skipped offset %d", offset)
			default:
			}
		})
	}
}

func TestHeaderSkipWaitsForEveryActiveHandler(t *testing.T) {
	for _, mode := range headerSkipModes {
		t.Run(mode, func(t *testing.T) {
			started := make(chan int64, 2)
			earlier, releaseEarlier := context.WithCancel(context.Background())
			defer releaseEarlier()
			later, releaseLater := context.WithCancel(context.Background())
			defer releaseLater()
			gates := map[int64]context.Context{100: earlier, 101: later}
			consumer, reader := startHeaderSkipWorkers(t, mode, 2, 1, time.Hour, 0,
				func(message *Message) error {
					gate, ok := gates[message.Offset]
					if !ok {
						t.Errorf("handler received skipped offset %d", message.Offset)
						return nil
					}
					started <- message.Offset
					<-gate.Done()
					return nil
				}, nil)

			reader.send(t, headerSkipRecord(100, false))
			reader.send(t, headerSkipRecord(101, false))
			active := []int64{
				awaitHeaderSkipEvent(t, started, "first handler"),
				awaitHeaderSkipEvent(t, started, "second handler"),
			}
			slices.Sort(active)
			if !slices.Equal(active, []int64{100, 101}) {
				t.Fatalf("active handlers %v, want [100 101]", active)
			}
			reader.send(t, headerSkipRecord(102, true))

			// One finished handler is not enough: offset 100 is still being processed.
			releaseLater()
			reader.expectNoCommit(t, 100*time.Millisecond)

			releaseEarlier()
			reader.expectCommit(t, 100, 101)
			if err := consumer.Stop(); err != nil {
				t.Fatal(err)
			}
			reader.expectCommit(t, 102)
		})
	}
}

func TestHeaderSkipDoesNotCountTowardGroupLimits(t *testing.T) {
	for _, mode := range headerSkipModes {
		t.Run(mode+"/count", func(t *testing.T) {
			started := make(chan int64, 2)
			ctx, release := context.WithCancel(context.Background())
			defer release()
			_, reader := startHeaderSkipWorkers(t, mode, 2, 1, time.Hour, 0,
				func(message *Message) error {
					started <- message.Offset
					<-ctx.Done()
					return nil
				}, nil)

			reader.send(t, headerSkipRecord(100, true))
			reader.send(t, headerSkipRecord(101, false))
			reader.send(t, headerSkipRecord(102, true))
			reader.send(t, headerSkipRecord(103, true))
			reader.send(t, headerSkipRecord(104, false))

			// Three skips in between must not shrink the group: both workers run together.
			active := []int64{
				awaitHeaderSkipEvent(t, started, "first handler"),
				awaitHeaderSkipEvent(t, started, "second handler"),
			}
			slices.Sort(active)
			if !slices.Equal(active, []int64{101, 104}) {
				t.Fatalf("active handlers %v, want [101 104]", active)
			}

			release()
			reader.expectCommit(t, 101, 104, 103)
		})
	}

	t.Run(headerSkipBatch+"/bytes", func(t *testing.T) {
		normal := headerSkipRecord(100, false)
		byteLimit := 2 * fromKafkaMessage(&normal).TotalSize()
		consumer, reader := startHeaderSkipConsumer(t, headerSkipBatch, 3, time.Hour, byteLimit,
			func(*Message) error { return nil }, nil)

		reader.send(t, normal)
		reader.send(t, headerSkipRecord(101, true))
		// Two normal records fit the byte limit exactly; the skip in between adds nothing.
		reader.send(t, headerSkipRecord(102, false))
		reader.expectNoCommit(t, 100*time.Millisecond)

		if err := consumer.Stop(); err != nil {
			t.Fatal(err)
		}
		reader.expectCommit(t, 100, 102, 101)
	})
}

func TestHeaderSkipOnlyFlush(t *testing.T) {
	for _, mode := range headerSkipModes {
		for _, trigger := range []string{"timer", "stop"} {
			t.Run(mode+"/"+trigger, func(t *testing.T) {
				duration := time.Hour
				if trigger == "timer" {
					duration = 30 * time.Millisecond
				}
				consumer, reader := startHeaderSkipConsumer(t, mode, 2, duration, 0,
					func(message *Message) error {
						t.Errorf("handler received skipped offset %d", message.Offset)
						return nil
					},
					func(messages []*Message) []*Message {
						t.Errorf("PreBatchFn called for a skip-only group: %d messages", len(messages))
						return messages
					})

				reader.send(t, headerSkipRecord(100, true))
				if trigger == "timer" {
					reader.expectCommit(t, 100)
					return
				}

				// More skips than the group limit: they stay buffered as one offset per partition.
				reader.send(t, headerSkipRecord(101, true))
				reader.send(t, headerSkipRecord(102, true))
				reader.expectNoCommit(t, 100*time.Millisecond)
				if err := consumer.Stop(); err != nil {
					t.Fatal(err)
				}
				reader.expectCommit(t, 102)
			})
		}
	}
}

func TestHeaderSkipDoesNotResetFlushTimer(t *testing.T) {
	for _, mode := range headerSkipModes {
		t.Run(mode, func(t *testing.T) {
			handled := make(chan int64, 100)
			_, reader := startHeaderSkipConsumer(t, mode, 100, 100*time.Millisecond, 0,
				func(message *Message) error {
					handled <- message.Offset
					return nil
				}, nil)
			reader.send(t, headerSkipRecord(100, false))

			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			deadline := time.After(750 * time.Millisecond)
			for offset := int64(101); ; offset++ {
				select {
				case offsets := <-reader.commits:
					if len(offsets) != 2 || offsets[0] != 100 || offsets[1] <= 100 {
						t.Fatalf("expected timer to flush the normal record and the last skip, got %v", offsets)
					}
					if offset := awaitHeaderSkipEvent(t, handled, "normal handler"); offset != 100 {
						t.Fatalf("handler received skipped offset %d", offset)
					}
					select {
					case offset := <-handled:
						t.Fatalf("handler received skipped offset %d", offset)
					default:
					}
					return
				case <-ticker.C:
					reader.send(t, headerSkipRecord(offset, true))
				case <-deadline:
					t.Fatal("skip traffic delayed the timer flush")
				}
			}
		})
	}
}

// startHeaderSkipConsumer runs a single consumer with limit workers,
// or a batch consumer with one worker and limit records per batch.
func startHeaderSkipConsumer(
	t *testing.T, mode string, limit int, duration time.Duration, byteLimit int,
	consume ConsumeFn, preBatch PreBatchFn,
) (Consumer, *headerSkipReader) {
	t.Helper()
	if mode == headerSkipBatch {
		return startHeaderSkipWorkers(t, mode, 1, limit, duration, byteLimit, consume, preBatch)
	}
	return startHeaderSkipWorkers(t, mode, limit, 1, duration, byteLimit, consume, preBatch)
}

// startHeaderSkipWorkers runs a consumer with the given concurrency; batchLimit applies to batch mode only.
func startHeaderSkipWorkers(
	t *testing.T, mode string, concurrency, batchLimit int, duration time.Duration, byteLimit int,
	consume ConsumeFn, preBatch PreBatchFn,
) (Consumer, *headerSkipReader) {
	t.Helper()
	reader := &headerSkipReader{
		records: make(chan kafka.Message),
		fetches: make(chan struct{}),
		commits: make(chan []int64, 128),
	}
	queueSize := concurrency
	if mode == headerSkipBatch {
		queueSize = batchLimit * concurrency
	}
	b := &base{
		r:                      reader,
		logger:                 NewZapLogger(LogLevelError),
		metric:                 &ConsumerMetric{},
		quit:                   make(chan struct{}),
		pause:                  make(chan struct{}),
		consumerState:          stateRunning,
		concurrency:            concurrency,
		incomingMessageStream:  make(chan *IncomingMessage, queueSize),
		messageProcessedStream: make(chan struct{}, concurrency),
		messageGroupDuration:   duration,
		skipMessageByHeaderFn: func(headers []kafka.Header) bool {
			return len(headers) > 0 && headers[0].Key == "skip"
		},
	}
	b.context, b.cancelFn = context.WithCancel(context.Background())

	var cons Consumer
	if mode == headerSkipBatch {
		b.batchConsumingStream = make(chan []*Message, concurrency)
		cons = &batchConsumer{
			base:                      b,
			messageGroupLimit:         batchLimit,
			messageGroupByteSizeLimit: byteLimit,
			preBatchFn:                preBatch,
			consumeFn: func(messages []*Message) error {
				for _, message := range messages {
					if err := consume(message); err != nil {
						return err
					}
				}
				return nil
			},
		}
	} else {
		b.singleConsumingStream = make(chan *Message, concurrency)
		cons = &consumer{base: b, consumeFn: consume}
	}
	cons.Consume()
	t.Cleanup(func() {
		if err := cons.Stop(); err != nil {
			t.Error(err)
		}
	})
	awaitHeaderSkipEvent(t, reader.fetches, "first fetch")
	return cons, reader
}

func headerSkipRecord(offset int64, skip bool) kafka.Message {
	record := kafka.Message{Topic: "topic", Partition: 0, Offset: offset}
	if skip {
		record.Headers = []kafka.Header{{Key: "skip"}}
	}
	return record
}

type headerSkipReader struct {
	records chan kafka.Message
	fetches chan struct{}
	commits chan []int64
}

func (r *headerSkipReader) FetchMessage(ctx context.Context, message *kafka.Message) error {
	select {
	case r.fetches <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case *message = <-r.records:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *headerSkipReader) CommitMessages(messages []kafka.Message) error {
	offsets := make([]int64, 0, len(messages))
	for _, message := range messages {
		offsets = append(offsets, message.Offset)
	}
	r.commits <- offsets
	return nil
}

func (r *headerSkipReader) Close() error { return nil }

func (r *headerSkipReader) send(t *testing.T, message kafka.Message) {
	t.Helper()
	select {
	case r.records <- message:
	case <-time.After(2 * time.Second):
		t.Fatalf("reader did not accept offset %d", message.Offset)
	}
	awaitHeaderSkipEvent(t, r.fetches, "next fetch")
}

func (r *headerSkipReader) expectCommit(t *testing.T, offsets ...int64) {
	t.Helper()
	if got := awaitHeaderSkipEvent(t, r.commits, "commit"); !slices.Equal(got, offsets) {
		t.Fatalf("committed %v, want %v", got, offsets)
	}
}

func (r *headerSkipReader) expectNoCommit(t *testing.T, wait time.Duration) {
	t.Helper()
	select {
	case offsets := <-r.commits:
		t.Fatalf("unexpected commit %v", offsets)
	case <-time.After(wait):
	}
}

func awaitHeaderSkipEvent[T any](t *testing.T, events <-chan T, name string) T {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
		var zero T
		return zero
	}
}
