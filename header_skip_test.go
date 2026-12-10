package kafka

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestHeaderSkipDoesNotCommitPastUnfinishedMessage(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan int64, 2)
			ctx, release := context.WithCancel(context.Background())
			defer release()
			_, reader := startHeaderSkipConsumer(t, mode, 1, time.Hour, 0,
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
			reader.expectCommit(t, 101)
			select {
			case offset := <-started:
				t.Fatalf("handler received skipped offset %d", offset)
			default:
			}
		})
	}
}

func TestHeaderSkipOnlyFlush(t *testing.T) {
	const byteLimitTrigger = "bytes"

	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			for _, trigger := range []string{"count", "timer", "stop", byteLimitTrigger} {
				if trigger == byteLimitTrigger && mode == "single" {
					continue
				}
				t.Run(trigger, func(t *testing.T) {
					first := headerSkipRecord(100, true)
					duration, limit, byteLimit := time.Hour, 2, 0
					switch trigger {
					case "timer":
						duration = 30 * time.Millisecond
					case byteLimitTrigger:
						limit, byteLimit = 3, 2*fromKafkaMessage(&first).TotalSize()-1
					}
					consumer, reader := startHeaderSkipConsumer(t, mode, limit, duration, byteLimit,
						func(message *Message) error {
							t.Errorf("handler received skipped offset %d", message.Offset)
							return nil
						},
						func(messages []*Message) []*Message {
							t.Errorf("PreBatchFn called for a skip-only group: %d messages", len(messages))
							return messages
						})

					reader.send(t, first)
					switch trigger {
					case "count":
						reader.send(t, headerSkipRecord(101, true))
						reader.expectCommit(t, 100, 101)
					case "timer":
						reader.expectCommit(t, 100)
					case "stop":
						if err := consumer.Stop(); err != nil {
							t.Fatal(err)
						}
						reader.expectCommit(t, 100)
					case byteLimitTrigger:
						reader.send(t, headerSkipRecord(101, true))
						reader.expectCommit(t, 100)
						if err := consumer.Stop(); err != nil {
							t.Fatal(err)
						}
						reader.expectCommit(t, 101)
					}
				})
			}
		})
	}
}

func TestHeaderSkipDoesNotResetFlushTimer(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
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
					if len(offsets) < 2 || offsets[0] != 100 || len(offsets) >= 100 {
						t.Fatalf("expected timer to flush the normal record and skips, got %v", offsets)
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

func startHeaderSkipConsumer(
	t *testing.T, mode string, limit int, duration time.Duration, byteLimit int,
	consume ConsumeFn, preBatch PreBatchFn,
) (Consumer, *headerSkipReader) {
	t.Helper()
	reader := &headerSkipReader{
		records: make(chan kafka.Message),
		fetches: make(chan struct{}),
		commits: make(chan []int64, 128),
	}
	b := &base{
		r:                     reader,
		logger:                NewZapLogger(LogLevelError),
		metric:                &ConsumerMetric{},
		quit:                  make(chan struct{}),
		pause:                 make(chan struct{}),
		consumerState:         stateRunning,
		incomingMessageStream: make(chan *IncomingMessage, limit),
		messageGroupDuration:  duration,
		skipMessageByHeaderFn: func(headers []kafka.Header) bool {
			return len(headers) > 0 && headers[0].Key == "skip"
		},
	}
	b.context, b.cancelFn = context.WithCancel(context.Background())

	var cons Consumer
	if mode == "batch" {
		b.concurrency = 1
		b.batchConsumingStream = make(chan []*Message, 1)
		cons = &batchConsumer{
			base:                      b,
			messageGroupLimit:         limit,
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
		b.concurrency = limit
		b.singleConsumingStream = make(chan *Message, limit)
		cons = &consumer{base: b, consumeFn: consume}
	}
	b.messageProcessedStream = make(chan struct{}, b.concurrency)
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
