package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/kafka-konsumer/v2"
	segmentio "github.com/segmentio/kafka-go"
)

func Test_Should_Produce_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	brokerAddress := "localhost:9092"

	t.Run("without interceptor", func(t *testing.T) {
		//Given

		topic := "produce-topic"
		producer, _ := kafka.NewProducer(&kafka.ProducerConfig{
			Writer: kafka.WriterConfig{AllowAutoTopicCreation: true, Topic: topic, Brokers: []string{brokerAddress}},
			Transport: &kafka.TransportConfig{
				MetadataTopics: []string{
					topic,
				},
			},
		})

		// When
		err := producer.Produce(context.Background(), kafka.Message{
			Key:   []byte("1"),
			Value: []byte(`foo`),
		})

		// Then
		if err != nil {
			t.Fatalf("Error while producing err %s", err.Error())
		}
	})

	t.Run("with interceptor", func(t *testing.T) {
		// Given
		topic := "produce-interceptor-topic"
		consumerGroup := "produce-topic-cg"
		interceptor := newMockProducerInterceptor()

		producer, _ := kafka.NewProducer(&kafka.ProducerConfig{
			Writer: kafka.WriterConfig{AllowAutoTopicCreation: true, Topic: topic, Brokers: []string{brokerAddress}},
			Transport: &kafka.TransportConfig{
				MetadataTopics: []string{
					topic,
				},
			},
		}, interceptor...)

		// When
		err := producer.Produce(context.Background(), kafka.Message{
			Key:   []byte("1"),
			Value: []byte(`foo`),
		})

		messageCh := make(chan *kafka.Message)

		consumerCfg := &kafka.ConsumerConfig{
			Reader: kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
			ConsumeFn: func(message *kafka.Message) error {
				messageCh <- message
				return nil
			},
		}

		consumer, _ := kafka.NewConsumer(consumerCfg)
		defer consumer.Stop()

		consumer.Consume()

		// Then

		if err != nil {
			t.Fatalf("Error while producing err %s", err.Error())
		}

		actual := <-messageCh
		if string(actual.Value) != "foo" {
			t.Fatalf("Value does not equal %s", actual.Value)
		}
		if string(actual.Key) != "1" {
			t.Fatalf("Key does not equal %s", actual.Key)
		}
		if len(actual.Headers) != 1 {
			t.Fatalf("Header size does not equal %d", len(actual.Headers))
		}
		if string(actual.Headers[0].Key) != xSourceAppKey {
			t.Fatalf("Header key does not equal %s", actual.Headers[0].Key)
		}
		if string(actual.Headers[0].Value) != xSourceAppValue {
			t.Fatalf("Header value does not equal %s", actual.Headers[0].Value)
		}
	})
}

func Test_Should_Batch_Produce_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "batch-produce-topic"
	brokerAddress := "localhost:9092"
	msgs := []kafka.Message{
		{
			Key:   []byte("1"),
			Value: []byte(`foo`),
		},
		{
			Key:   []byte("2"),
			Value: []byte(`bar`),
		},
	}

	t.Run("without interceptor", func(t *testing.T) {
		producer, _ := kafka.NewProducer(&kafka.ProducerConfig{
			Writer: kafka.WriterConfig{AllowAutoTopicCreation: true, Topic: topic, Brokers: []string{brokerAddress}}})

		// When
		err := producer.ProduceBatch(context.Background(), msgs)

		// Then
		if err != nil {
			t.Fatalf("Error while producing err %s", err.Error())
		}
	})

	t.Run("with interceptor", func(t *testing.T) {
		interceptors := newMockProducerInterceptor()

		producer, _ := kafka.NewProducer(&kafka.ProducerConfig{
			Writer: kafka.WriterConfig{AllowAutoTopicCreation: true, Topic: topic, Brokers: []string{brokerAddress}}}, interceptors...)

		// When
		err := producer.ProduceBatch(context.Background(), msgs)

		// Then
		if err != nil {
			t.Fatalf("Error while producing err %s", err.Error())
		}
	})
}

func Test_Should_Consume_Message_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "topic"
	consumerGroup := "topic-cg"
	brokerAddress := "localhost:9092"

	conn, cleanUp := createTopicAndWriteMessages(t, topic, []segmentio.Message{{Topic: topic, Key: []byte("1"), Value: []byte(`foo`)}})
	defer cleanUp()

	messageCh := make(chan *kafka.Message)

	consumerCfg := &kafka.ConsumerConfig{
		Reader: kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		ConsumeFn: func(message *kafka.Message) error {
			messageCh <- message
			return nil
		},
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	actual := <-messageCh
	if string(actual.Value) != "foo" {
		t.Fatalf("Value does not equal %s", actual.Value)
	}
	if string(actual.Key) != "1" {
		t.Fatalf("Key does not equal %s", actual.Key)
	}

	o, _ := conn.ReadLastOffset()
	if o != 1 {
		t.Fatalf("offset %v must be equal to 1", o)
	}
}

func Test_Should_Pause_And_Resume_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "pause-topic"
	consumerGroup := "pause-topic-cg"
	brokerAddress := "localhost:9092"

	conn, cleanUp := createTopicAndWriteMessages(t, topic, nil)
	defer cleanUp()

	messageCh := make(chan *kafka.Message)

	consumerCfg := &kafka.ConsumerConfig{
		Reader: kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		ConsumeFn: func(message *kafka.Message) error {
			messageCh <- message
			return nil
		},
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	producer := &segmentio.Writer{
		Topic:                  topic,
		Addr:                   segmentio.TCP(brokerAddress),
		AllowAutoTopicCreation: true,
	}

	// When
	consumer.Pause()

	err := producer.WriteMessages(context.Background(), []segmentio.Message{{}, {}, {}}...)
	if err != nil {
		t.Fatalf("error producing step %s", err.Error())
	}

	// Then
	timeoutCtx, cancelFn := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFn()

	select {
	case <-timeoutCtx.Done():
		o, _ := conn.ReadLastOffset()
		if o != 3 {
			t.Fatalf("offset %v must be equal to 3", o)
		}
	case <-messageCh:
		t.Fatal("Consumer is Pause Mode so it is not possible to consume message!")
	}

	// When
	consumer.Resume()

	// Then
	<-messageCh
	<-messageCh
	<-messageCh
}

func Test_Should_Batch_Consume_Messages_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "batch-topic"
	consumerGroup := "batch-topic-cg"
	brokerAddress := "localhost:9092"

	messages := []segmentio.Message{
		{Topic: topic, Partition: 0, Offset: 1, Key: []byte("1"), Value: []byte(`foo1`)},
		{Topic: topic, Partition: 0, Offset: 2, Key: []byte("2"), Value: []byte(`foo2`)},
		{Topic: topic, Partition: 0, Offset: 3, Key: []byte("3"), Value: []byte(`foo3`)},
		{Topic: topic, Partition: 0, Offset: 4, Key: []byte("4"), Value: []byte(`foo4`)},
		{Topic: topic, Partition: 0, Offset: 5, Key: []byte("5"), Value: []byte(`foo5`)},
	}

	conn, cleanUp := createTopicAndWriteMessages(t, topic, messages)
	defer cleanUp()

	messagesLen := make(chan int)

	consumerCfg := &kafka.ConsumerConfig{
		MessageGroupDuration: time.Second,
		Reader:               kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		BatchConfiguration: &kafka.BatchConfiguration{
			MessageGroupLimit: 100,
			BatchConsumeFn: func(messages []*kafka.Message) error {
				messagesLen <- len(messages)
				return nil
			},
		},
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	actual := <-messagesLen

	if actual != 5 {
		t.Fatalf("Message length does not equal %d", actual)
	}

	o, _ := conn.ReadLastOffset()
	if o != 5 {
		t.Fatalf("offset %v must be equal to 5", o)
	}
}

func Test_Should_Batch_Retry_Only_Failed_Messages_When_Transactional_Retry_Is_Disabled(t *testing.T) {
	// Given
	t.Parallel()
	topic := "nontransactional-cronsumer-topic"
	consumerGroup := "nontransactional-cronsumer-cg"
	brokerAddress := "localhost:9092"

	retryTopic := "nontransactional-retry-topic"

	_, cleanUp := createTopicAndWriteMessages(t, topic, []segmentio.Message{
		{Topic: topic, Partition: 0, Offset: 1, Key: []byte("1"), Value: []byte(`foo1`)},
		{Topic: topic, Partition: 0, Offset: 2, Key: []byte("2"), Value: []byte(`foo2`)},
		{Topic: topic, Partition: 0, Offset: 3, Key: []byte("3"), Value: []byte(`foo3`)},
		{Topic: topic, Partition: 0, Offset: 4, Key: []byte("4"), Value: []byte(`foo4`)},
		{Topic: topic, Partition: 0, Offset: 5, Key: []byte("5"), Value: []byte(`foo5`)},
	})
	defer cleanUp()

	retryConn, cleanUpThisToo := createTopicAndWriteMessages(t, retryTopic, nil)
	defer cleanUpThisToo()

	consumerCfg := &kafka.ConsumerConfig{
		TransactionalRetry: kafka.NewBoolPtr(false),
		Reader:             kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		RetryEnabled:       true,
		RetryConfiguration: kafka.RetryConfiguration{
			Brokers:       []string{brokerAddress},
			Topic:         retryTopic,
			StartTimeCron: "*/5 * * * *",
			WorkDuration:  4 * time.Minute,
			MaxRetry:      3,
		},
		MessageGroupDuration: 20 * time.Second,
		BatchConfiguration: &kafka.BatchConfiguration{
			MessageGroupLimit: 5,
			BatchConsumeFn: func(messages []*kafka.Message) error {
				messages[1].IsFailed = true
				return errors.New("err")
			},
		},
		LogLevel: kafka.LogLevelError,
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	var expectedOffset int64 = 1
	conditionFunc := func() bool {
		lastOffset, _ := retryConn.ReadLastOffset()
		return lastOffset == expectedOffset
	}

	assertEventually(t, conditionFunc, 45*time.Second, time.Second)
}

func Test_Should_Integrate_With_Kafka_Cronsumer_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "cronsumer-topic"
	consumerGroup := "cronsumer-cg"
	brokerAddress := "localhost:9092"

	retryTopic := "retry-topic"

	_, cleanUp := createTopicAndWriteMessages(t, topic, []segmentio.Message{{Topic: topic, Key: []byte("1"), Value: []byte(`foo`)}})
	defer cleanUp()

	retryConn, cleanUpThisToo := createTopicAndWriteMessages(t, retryTopic, nil)
	defer cleanUpThisToo()

	consumerCfg := &kafka.ConsumerConfig{
		Reader:       kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		RetryEnabled: true,
		RetryConfiguration: kafka.RetryConfiguration{
			Brokers:       []string{brokerAddress},
			Topic:         retryTopic,
			StartTimeCron: "*/1 * * * *",
			WorkDuration:  50 * time.Second,
			MaxRetry:      3,
			LogLevel:      "error",
		},
		ConsumeFn: func(message *kafka.Message) error {
			return errors.New("err occurred")
		},
		LogLevel: kafka.LogLevelError,
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	var expectedOffset int64 = 1
	conditionFunc := func() bool {
		lastOffset, _ := retryConn.ReadLastOffset()
		return lastOffset == expectedOffset
	}

	assertEventually(t, conditionFunc, 45*time.Second, time.Second)
}

func Test_Should_Propagate_Custom_Headers_With_Kafka_Cronsumer_Successfully(t *testing.T) {
	// Given
	t.Parallel()
	topic := "cronsumer-header-topic"
	consumerGroup := "cronsumer-header-cg"
	brokerAddress := "localhost:9092"

	retryTopic := "exception-topic"

	_, cleanUp := createTopicAndWriteMessages(t, topic, []segmentio.Message{
		{Topic: topic, Key: []byte("1"), Value: []byte(`foo`)}},
	)
	defer cleanUp()

	retryConn, cleanUpThisToo := createTopicAndWriteMessages(t, retryTopic, nil)
	defer cleanUpThisToo()

	consumerCfg := &kafka.ConsumerConfig{
		Reader:       kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		RetryEnabled: true,
		RetryConfiguration: kafka.RetryConfiguration{
			Brokers:       []string{brokerAddress},
			Topic:         retryTopic,
			StartTimeCron: "*/1 * * * *",
			WorkDuration:  50 * time.Second,
			MaxRetry:      3,
			LogLevel:      "error",
		},
		ConsumeFn: func(message *kafka.Message) error {
			message.AddHeader(kafka.Header{Key: "custom_exception_header", Value: []byte("custom_exception_value")})

			return errors.New("err occurred")
		},
		LogLevel: kafka.LogLevelError,
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	var expectedOffset int64 = 1
	conditionFunc := func() bool {
		lastOffset, _ := retryConn.ReadLastOffset()
		return lastOffset == expectedOffset
	}

	assertEventually(t, conditionFunc, 45*time.Second, time.Second)
	msg, err := retryConn.ReadMessage(10_000)
	if err != nil {
		t.Fatal("error reading message")
	}
	if len(msg.Headers) != 2 {
		t.Fatal("msg header must be length of 2")
	}
	if msg.Headers[0].Key != "custom_exception_header" {
		t.Fatal("key must be custom_exception_header")
	}
	if !bytes.Equal(msg.Headers[0].Value, []byte("custom_exception_value")) {
		t.Fatal("value must be custom_exception_value")
	}
	if msg.Headers[1].Key != errMessageKey {
		t.Fatalf("key must be %s", errMessageKey)
	}
	if !bytes.Equal(msg.Headers[1].Value, []byte("err occurred")) {
		t.Fatal("err occurred")
	}
}

func Test_Should_Batch_Consume_With_PreBatch_Enabled(t *testing.T) {
	// Given
	t.Parallel()
	topic := "batch-topic-prebatch-enabled"
	consumerGroup := "batch-topic-prebatch-cg"
	brokerAddress := "localhost:9092"

	messages := []segmentio.Message{
		{Topic: topic, Partition: 0, Offset: 1, Key: []byte("1"), Value: []byte(`foo1`)},
		{Topic: topic, Partition: 0, Offset: 2, Key: []byte("2"), Value: []byte(`foo2`)},
		{Topic: topic, Partition: 0, Offset: 3, Key: []byte("3"), Value: []byte(`foo3`)},
		{Topic: topic, Partition: 0, Offset: 4, Key: []byte("4"), Value: []byte(`foo4`)},
		{Topic: topic, Partition: 0, Offset: 5, Key: []byte("5"), Value: []byte(`foo5`)},
	}

	conn, cleanUp := createTopicAndWriteMessages(t, topic, messages)
	defer cleanUp()

	messagesLen := make(chan int)

	consumerCfg := &kafka.ConsumerConfig{
		MessageGroupDuration: time.Second,
		Reader:               kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: topic, GroupID: consumerGroup},
		BatchConfiguration: &kafka.BatchConfiguration{
			MessageGroupLimit: 100,
			PreBatchFn: func(messages []*kafka.Message) []*kafka.Message {
				// assume that, there is couple of logic here
				return messages[:3]
			},
			BatchConsumeFn: func(messages []*kafka.Message) error {
				messagesLen <- len(messages)
				return nil
			},
		},
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	actual := <-messagesLen

	if actual != 3 {
		t.Fatalf("Message length does not equal %d", actual)
	}

	o, _ := conn.ReadLastOffset()
	if o != 5 {
		t.Fatalf("offset %v must be equal to 5", o)
	}
}

func Test_Header_Skip_Should_Commit_After_Earlier_Message(t *testing.T) {
	t.Parallel()
	const broker = "localhost:9092"
	const commitInterval = 50 * time.Millisecond

	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			topic := fmt.Sprintf("header-skip-%s-%d", mode, time.Now().UnixNano())
			conn, cleanUp := createTopicAndWriteMessages(t, topic, nil)
			defer conn.Close()
			defer cleanUp()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			filtered := make(chan struct{}, 1)
			releaseCtx, release := context.WithCancel(context.Background())
			defer release()
			handled := make(chan int64, 2)
			consume := func(message *kafka.Message) error {
				handled <- message.Offset
				<-releaseCtx.Done()
				return nil
			}
			cfg := &kafka.ConsumerConfig{
				Reader: kafka.ReaderConfig{
					Brokers: []string{broker}, Topic: topic, GroupID: topic, StartOffset: segmentio.FirstOffset,
				},
				Concurrency:    1,
				CommitInterval: commitInterval,
				ConsumeFn:      consume,
				SkipMessageByHeaderFn: func(headers []kafka.Header) bool {
					if len(headers) == 1 && headers[0].Key == "SkipMessage" {
						select {
						case filtered <- struct{}{}:
						default:
						}
						return true
					}
					return false
				},
			}
			if mode == "batch" {
				cfg.ConsumeFn = nil
				cfg.BatchConfiguration = &kafka.BatchConfiguration{
					MessageGroupLimit: 1,
					BatchConsumeFn: func(messages []*kafka.Message) error {
						return consume(messages[0])
					},
				}
			}
			consumer, err := kafka.NewConsumer(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				release()
				if err := consumer.Stop(); err != nil {
					t.Error(err)
				}
			}()
			consumer.Consume()

			if _, err := conn.WriteMessages(segmentio.Message{Key: []byte("normal")}); err != nil {
				t.Fatal(err)
			}
			select {
			case offset := <-handled:
				if offset != 0 {
					t.Fatalf("normal handler received offset %d, want 0", offset)
				}
			case <-ctx.Done():
				t.Fatal("normal record did not reach the handler")
			}
			if _, err := conn.WriteMessages(segmentio.Message{
				Key:     []byte("skip"),
				Headers: []segmentio.Header{{Key: "SkipMessage"}},
			}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-filtered:
			case <-ctx.Done():
				t.Fatal("skipped record did not reach the header filter")
			}

			client := &segmentio.Client{Addr: segmentio.TCP(broker), Timeout: time.Second}
			fetchOffset := func() (int64, error) {
				result, err := client.OffsetFetch(ctx, &segmentio.OffsetFetchRequest{
					GroupID: topic, Topics: map[string][]int{topic: {0}},
				})
				if err != nil {
					return -1, err
				}
				if result.Error != nil {
					return -1, result.Error
				}
				if partitions := result.Topics[topic]; len(partitions) > 0 {
					return partitions[0].CommittedOffset, partitions[0].Error
				}
				return -1, nil
			}
			ticker := time.NewTicker(commitInterval)
			defer ticker.Stop()
			for i := 0; i < 5; i++ {
				<-ticker.C
				offset, err := fetchOffset()
				if err != nil {
					t.Fatal(err)
				}
				if offset > 0 {
					t.Fatalf("broker committed %d while the earlier handler was blocked", offset)
				}
			}

			release()
			if !assertEventually(t, func() bool {
				offset, err := fetchOffset()
				return err == nil && offset == 2
			}, time.Second*3, commitInterval) {
				t.Fatal("broker did not commit both records after the handler finished")
			}
			select {
			case offset := <-handled:
				t.Fatalf("handler received skipped offset %d", offset)
			default:
			}
		})
	}
}

func Test_Should_Send_Directly_To_DeadLetter_On_Single_Consume(t *testing.T) {
	// Given
	t.Parallel()
	brokerAddress := "localhost:9092"

	sourceTopic := "direct-deadletter-single-topic"
	deadLetterTopic := "direct-deadletter-single-error-topic"
	consumerGroup := "direct-deadletter-single-cg"

	_, cleanUp := createTopicAndWriteMessages(t, sourceTopic, []segmentio.Message{{Topic: sourceTopic, Key: []byte("1"), Value: []byte(`foo`)}})
	defer cleanUp()

	deadLetterConn, cleanUpDeadLetter := createTopicAndWriteMessages(t, deadLetterTopic, nil)
	defer cleanUpDeadLetter()

	consumerCfg := &kafka.ConsumerConfig{
		Reader:          kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: sourceTopic, GroupID: consumerGroup},
		DeadLetterTopic: deadLetterTopic,
		ConsumeFn: func(message *kafka.Message) error {
			message.SendDirectToDeadLetter = true
			message.ErrDescription = "custom direct error"
			return errors.New("err")
		},
		LogLevel: kafka.LogLevelError,
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then
	var expectedOffset int64 = 1
	conditionFunc := func() bool {
		lastOffset, _ := deadLetterConn.ReadLastOffset()
		return lastOffset == expectedOffset
	}
	assertEventually(t, conditionFunc, 45*time.Second, time.Second)

	msg, err := deadLetterConn.ReadMessage(10_000)
	if err != nil {
		t.Fatal("error reading dead letter message")
	}
	if !bytes.Equal(msg.Key, []byte("1")) {
		t.Fatalf("dead letter message key must be 1, got %s", string(msg.Key))
	}
	if !bytes.Equal(msg.Value, []byte("foo")) {
		t.Fatalf("dead letter message value must be foo, got %s", string(msg.Value))
	}

	var errHeaderFound bool
	for _, h := range msg.Headers {
		if h.Key == errMessageKey {
			errHeaderFound = true
			if !bytes.Equal(h.Value, []byte("custom direct error")) {
				t.Fatalf("%s must be 'custom direct error', got %s", errMessageKey, string(h.Value))
			}
		}
	}
	if !errHeaderFound {
		t.Fatalf("%s header not found on dead letter message", errMessageKey)
	}
}

func Test_Should_Send_Directly_To_DeadLetter_On_Batch_Consume(t *testing.T) {
	// Given
	t.Parallel()
	brokerAddress := "localhost:9092"

	sourceTopic := "direct-deadletter-batch-topic"
	deadLetterTopic := "direct-deadletter-batch-error-topic"
	consumerGroup := "direct-deadletter-batch-cg"

	messages := []segmentio.Message{
		{Topic: sourceTopic, Partition: 0, Offset: 1, Key: []byte("1"), Value: []byte(`foo1`)},
		{Topic: sourceTopic, Partition: 0, Offset: 2, Key: []byte("2"), Value: []byte(`foo2`)},
		{Topic: sourceTopic, Partition: 0, Offset: 3, Key: []byte("3"), Value: []byte(`foo3`)},
		{Topic: sourceTopic, Partition: 0, Offset: 4, Key: []byte("4"), Value: []byte(`foo4`)},
		{Topic: sourceTopic, Partition: 0, Offset: 5, Key: []byte("5"), Value: []byte(`foo5`)},
	}

	_, cleanUp := createTopicAndWriteMessages(t, sourceTopic, messages)
	defer cleanUp()

	deadLetterConn, cleanUpDeadLetter := createTopicAndWriteMessages(t, deadLetterTopic, nil)
	defer cleanUpDeadLetter()

	consumerCfg := &kafka.ConsumerConfig{
		MessageGroupDuration: time.Second,
		Reader:               kafka.ReaderConfig{Brokers: []string{brokerAddress}, Topic: sourceTopic, GroupID: consumerGroup},
		DeadLetterTopic:      deadLetterTopic,
		BatchConfiguration: &kafka.BatchConfiguration{
			MessageGroupLimit: 100,
			BatchConsumeFn: func(msgs []*kafka.Message) error {
				for _, m := range msgs {
					if string(m.Key) == "2" || string(m.Key) == "4" {
						m.SendDirectToDeadLetter = true
						m.ErrDescription = string(m.Key) + " error"
					}
				}
				return errors.New("batch processing error")
			},
		},
		LogLevel: kafka.LogLevelError,
	}

	consumer, _ := kafka.NewConsumer(consumerCfg)
	defer consumer.Stop()

	consumer.Consume()

	// Then: expect 2 messages on dead letter
	var expectedOffset int64 = 2
	conditionFunc := func() bool {
		lastOffset, _ := deadLetterConn.ReadLastOffset()
		return lastOffset == expectedOffset
	}
	assertEventually(t, conditionFunc, 45*time.Second, time.Second)

	// Read and verify the two dead-lettered messages
	seen := map[string]bool{"2": false, "4": false}
	for i := 0; i < 2; i++ {
		msg, err := deadLetterConn.ReadMessage(10_000)
		if err != nil {
			t.Fatal("error reading dead letter message")
		}
		k := string(msg.Key)
		if k != "2" && k != "4" {
			t.Fatalf("unexpected key on dead letter topic: %s", k)
		}

		var errHeaderFound bool
		for _, h := range msg.Headers {
			if h.Key == errMessageKey {
				errHeaderFound = true
				expected := k + " error"
				if !bytes.Equal(h.Value, []byte(expected)) {
					t.Fatalf("%s must be '%s', got %s", errMessageKey, expected, string(h.Value))
				}
			}
		}
		if !errHeaderFound {
			t.Fatalf("%s header not found on dead letter message", errMessageKey)
		}
		seen[k] = true
	}

	if !seen["2"] || !seen["4"] {
		t.Fatal("dead letter messages with keys '2' and '4' must be seen")
	}
}

func createTopicAndWriteMessages(t *testing.T, topicName string, messages []segmentio.Message) (*segmentio.Conn, func()) {
	t.Helper()

	conn, err := segmentio.DialLeader(context.Background(), "tcp", "localhost:9092", topicName, 0)
	if err != nil {
		t.Fatalf("error while creating topic %s", err)
	}

	cleanUp := func() {
		if err := conn.DeleteTopics(topicName); err != nil {
			fmt.Println("err deleting topic", err.Error())
		}
	}

	if messages != nil {
		producer := &segmentio.Writer{
			Addr:                   segmentio.TCP("localhost:9092"),
			AllowAutoTopicCreation: true,
		}

		err = producer.WriteMessages(context.Background(), messages...)
		if err != nil {
			t.Fatalf("err during write message %s", err.Error())
		}
	}

	return conn, cleanUp
}

func assertEventually(t *testing.T, condition func() bool, waitFor time.Duration, tick time.Duration) bool {
	t.Helper()

	ch := make(chan bool, 1)

	timer := time.NewTimer(waitFor)
	defer timer.Stop()

	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for tick := ticker.C; ; {
		select {
		case <-timer.C:
			t.Errorf("Condition never satisfied")
			return false
		case <-tick:
			tick = nil
			go func() { ch <- condition() }()
		case v := <-ch:
			if v {
				return true
			}
			tick = ticker.C
		}
	}
}

type mockProducerInterceptor struct{}

const (
	xSourceAppKey   = "x-source-app"
	xSourceAppValue = "kafka-konsumer"
	errMessageKey   = "x-error-message"
)

func (i *mockProducerInterceptor) OnProduce(ctx kafka.ProducerInterceptorContext) {
	ctx.Message.Headers = append(ctx.Message.Headers, kafka.Header{
		Key:   xSourceAppKey,
		Value: []byte(xSourceAppValue),
	})
}

func newMockProducerInterceptor() []kafka.ProducerInterceptor {
	return []kafka.ProducerInterceptor{&mockProducerInterceptor{}}
}
