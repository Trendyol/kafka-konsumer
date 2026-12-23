package kafka

import (
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/segmentio/kafka-go"

	kcronsumer "github.com/Trendyol/kafka-cronsumer/pkg/kafka"
)

type batchConsumer struct {
	*base

	consumeFn  BatchConsumeFn
	preBatchFn PreBatchFn

	messageGroupLimit         int
	messageGroupByteSizeLimit int

	// Written before dispatching chunks and cleared after all workers finish.
	// Workers only read this snapshot, so hooks cannot alter metric timestamps.
	originalTimestamps map[messageIdentity]time.Time
}

type messageIdentity struct {
	topic     string
	partition int
	offset    int64
}

func identityOf(message *Message) messageIdentity {
	return messageIdentity{topic: message.Topic, partition: message.Partition, offset: message.Offset}
}

func (b *batchConsumer) Pause() {
	b.base.Pause()
}

func (b *batchConsumer) Resume() {
	b.base.Resume()
}

func newBatchConsumer(cfg *ConsumerConfig) (Consumer, error) {
	consumerBase, err := newBase(cfg, cfg.BatchConfiguration.MessageGroupLimit*cfg.Concurrency)
	if err != nil {
		return nil, err
	}

	messageGroupByteSizeLimit, err := resolveUnionIntOrStringValue(cfg.BatchConfiguration.MessageGroupByteSizeLimit)
	if err != nil {
		return nil, err
	}

	c := batchConsumer{
		base:                      consumerBase,
		consumeFn:                 cfg.BatchConfiguration.BatchConsumeFn,
		preBatchFn:                cfg.BatchConfiguration.PreBatchFn,
		messageGroupLimit:         cfg.BatchConfiguration.MessageGroupLimit,
		messageGroupByteSizeLimit: messageGroupByteSizeLimit,
	}

	if cfg.RetryEnabled {
		c.base.setupCronsumer(cfg, c.runKonsumerFn)
	}

	if cfg.APIEnabled {
		c.base.setupAPI(cfg, c.metric)
	}

	return &c, nil
}

func (b *batchConsumer) runKonsumerFn(message kcronsumer.Message) error {
	msgList := []*Message{toMessage(message)}

	if b.preBatchFn != nil {
		// BatchConsumeFn relies on PreBatch output (e.g. WriterData) on the retry path as well
		if msgList = b.preBatchFn(msgList); len(msgList) == 0 {
			return nil
		}
	}

	consumeErr := b.consumeFn(msgList)

	var retryErr, deadLetterErr error
	deadLetterMessages := make([]Message, 0, len(msgList))
	for _, msg := range msgList {
		msgErr := consumeErr
		if msg.ErrDescription != "" {
			msgErr = errors.New(msg.ErrDescription)
		}
		if msgErr == nil {
			continue
		}

		// Without a dead letter producer, message follows the normal retry flow
		if msg.SendDirectToDeadLetter && b.deadLetterProducer != nil {
			deadLetterErr = msgErr
			deadLetterMessages = append(deadLetterMessages, msg.toDeadLetterMessage(msgErr))
		} else if retryErr == nil {
			retryErr = msgErr
		}
	}

	if len(deadLetterMessages) > 0 {
		if err := b.sendToDeadLetterWithBackoff(deadLetterMessages...); err != nil {
			b.logger.Errorf("Error producing retried messages to dead letter topic, messages will be retried. Error: %s", err.Error())
			return deadLetterErr
		}
	}

	return retryErr
}

func (b *batchConsumer) GetMetricCollectors() []prometheus.Collector {
	return b.base.GetMetricCollectors()
}

func (b *batchConsumer) Consume() {
	go b.subprocesses.Start()

	b.wg.Add(1)
	go b.startConsume()

	b.wg.Add(b.concurrency)
	b.setupConcurrentWorkers()

	b.wg.Add(1)
	go b.startBatch()
}

func (b *batchConsumer) startBatch() {
	defer b.wg.Done()

	flushTimer := time.NewTimer(b.messageGroupDuration)
	defer flushTimer.Stop()

	maximumMessageLimit := b.messageGroupLimit * b.concurrency
	maximumMessageByteSizeLimit := b.messageGroupByteSizeLimit * b.concurrency

	messages := make([]*Message, 0, maximumMessageLimit)
	commitMessages := make([]kafka.Message, 0, maximumMessageLimit)
	messageByteSize := 0
	skipped := skippedMessages{}

	flushBatch := func(reason string) {
		if len(messages) == 0 && len(skipped) == 0 {
			return
		}

		commitMessages = skipped.drainInto(commitMessages)
		b.consume(&messages, &commitMessages, &messageByteSize)

		b.logger.Debugf("[batchConsumer] Flushed batch, reason=%s", reason)

		// After flushing, we always reset the timer
		// But first we need to stop it and drain any event that might be pending
		if !flushTimer.Stop() {
			drainTimer(flushTimer)
		}

		// Now reset to start a new "rolling" interval
		flushTimer.Reset(b.messageGroupDuration)
	}

	for {
		select {
		case <-flushTimer.C:
			flushBatch("time-based (rolling timer)")
		case msg, ok := <-b.incomingMessageStream:
			if !ok {
				flushBatch("channel-closed (final flush)")
				close(b.batchConsumingStream)
				close(b.messageProcessedStream)
				return
			}

			if msg.skipProcessing {
				// A skipped record is commit-only: it does not count toward the group limits,
				// and it starts the flush deadline only when it opens a group, so that
				// skip traffic cannot keep extending it.
				if len(messages) == 0 && len(skipped) == 0 {
					if !flushTimer.Stop() {
						drainTimer(flushTimer)
					}
					flushTimer.Reset(b.messageGroupDuration)
				}
				skipped.add(msg.kafkaMessage)
				continue
			}

			msgSize := msg.message.TotalSize()

			// Check if there is an enough byte in batch, if not flush it.
			if maximumMessageByteSizeLimit != 0 && messageByteSize+msgSize > maximumMessageByteSizeLimit {
				flushBatch("byte-size-limit")
			}

			messages = append(messages, msg.message)
			commitMessages = append(commitMessages, *msg.kafkaMessage)
			messageByteSize += msgSize

			// Check if there is an enough size in batch, if not flush it.
			if len(messages) == maximumMessageLimit {
				flushBatch("message-count-limit")
			} else {
				// Rolling timer logic: reset the timer each time we get a new message
				// Because we "stop" it, we might need to drain the channel
				if !flushTimer.Stop() {
					drainTimer(flushTimer)
				}
				flushTimer.Reset(b.messageGroupDuration)
			}
		}
	}
}

func (b *batchConsumer) setupConcurrentWorkers() {
	for i := 0; i < b.concurrency; i++ {
		go func() {
			defer b.wg.Done()
			for messages := range b.batchConsumingStream {
				b.process(messages)
				b.messageProcessedStream <- struct{}{}
			}
		}()
	}
}

func chunkMessagesOptimized(allMessages []*Message, chunkSize int, chunkByteSize int) [][]*Message {
	if chunkSize <= 0 {
		panic("chunkSize must be greater than 0")
	}

	var chunks [][]*Message
	totalMessages := len(allMessages)
	estimatedChunks := (totalMessages + chunkSize - 1) / chunkSize
	chunks = make([][]*Message, 0, estimatedChunks)

	var currentChunk []*Message
	currentChunk = make([]*Message, 0, chunkSize)
	currentChunkBytes := 0

	for _, message := range allMessages {
		messageByteSize := len(message.Value)

		// Check if adding this message would exceed either the chunk size or the byte size
		if len(currentChunk) >= chunkSize || (chunkByteSize > 0 && currentChunkBytes+messageByteSize > chunkByteSize) {
			if len(currentChunk) > 0 {
				chunks = append(chunks, currentChunk)
				currentChunk = make([]*Message, 0, chunkSize)
				currentChunkBytes = 0
			}
		}

		// An oversized message cannot be split, so it is processed in its own chunk.
		// Add the message to the current chunk
		currentChunk = append(currentChunk, message)
		currentChunkBytes += messageByteSize
	}

	// Add the last chunk if it has any messages
	if len(currentChunk) > 0 {
		chunks = append(chunks, currentChunk)
	}

	return chunks
}

func (b *batchConsumer) consume(allMessages *[]*Message, commitMessages *[]kafka.Message, messageByteSizeLimit *int) {
	chunks := chunkMessagesOptimized(*allMessages, b.messageGroupLimit, b.messageGroupByteSizeLimit)

	if b.preBatchFn != nil && len(*allMessages) > 0 {
		b.originalTimestamps = make(map[messageIdentity]time.Time, len(*allMessages))
		for _, message := range *allMessages {
			b.originalTimestamps[identityOf(message)] = message.Time
		}
		preBatchResult := b.preBatchFn(*allMessages)
		chunks = chunkMessagesOptimized(preBatchResult, b.messageGroupLimit, b.messageGroupByteSizeLimit)
	}

	// Send the messages to process
	for _, chunk := range chunks {
		b.batchConsumingStream <- chunk
	}

	// Wait the messages to be processed
	for i := 0; i < len(chunks); i++ {
		<-b.messageProcessedStream
	}
	b.originalTimestamps = nil

	if err := b.r.CommitMessages(*commitMessages); err != nil {
		b.logger.Errorf("Commit Error %s,", err.Error())
	}

	// Clearing resources
	*commitMessages = (*commitMessages)[:0]
	*allMessages = (*allMessages)[:0]
	*messageByteSizeLimit = 0
}

func countFailedMessages(chunkMessages []*Message) int64 {
	var errorCount int64
	for i := range chunkMessages {
		if chunkMessages[i].IsFailed {
			errorCount++
		}
	}
	return errorCount
}

func (b *batchConsumer) process(chunkMessages []*Message) {
	handlerStart := time.Now()
	for _, message := range chunkMessages {
		timestamp := message.Time
		if b.originalTimestamps != nil {
			// Unmatched hook output has no original Kafka timestamp to measure.
			timestamp = b.originalTimestamps[identityOf(message)]
		}
		b.metric.observeMessageQueueLatency(&Message{Topic: message.Topic, Time: timestamp}, b.consumerGroup, handlerStart)
	}
	consumeErr := b.consumeFn(chunkMessages)
	deadLettered := 0

	if consumeErr != nil {
		// Handle SendDirectToDeadLetter messages first
		deadLetterMessages := make([]Message, 0, len(chunkMessages))
		remainingMessages := make([]*Message, 0, len(chunkMessages))

		for _, msg := range chunkMessages {
			if msg.SendDirectToDeadLetter {
				deadLetterMessages = append(deadLetterMessages, msg.toDeadLetterMessage(consumeErr))
			} else {
				remainingMessages = append(remainingMessages, msg)
			}
		}

		if len(deadLetterMessages) > 0 {
			// Send SendDirectToDeadLetter=true messages to dead letter topic
			if err := b.sendToDeadLetterWithBackoff(deadLetterMessages...); err != nil {
				errorMsg := fmt.Sprintf(
					"Error producing messages to dead letter topic. Error: %s", err.Error())
				b.logger.Error(errorMsg)
				panic(errorMsg)
			}

			b.metric.IncrementTotalUnprocessedMessagesCounter(int64(len(deadLetterMessages)))
			deadLettered = len(deadLetterMessages)
		}

		// Process remaining messages with normal logic if any
		if len(remainingMessages) > 0 {
			if b.transactionalRetry {
				b.logger.Warnf("Consume Function Err %s, Messages will be retried", consumeErr.Error())
				// Try to process same messages again for resolving transient network errors etc.
				if consumeErr = b.consumeFn(remainingMessages); consumeErr != nil {
					b.logger.Warnf("Consume Function Again Err %s, messages are sending to exception/retry topic %s", consumeErr.Error(), b.retryTopic)
					b.metric.IncrementTotalUnprocessedMessagesCounter(int64(len(remainingMessages)))
				}
			} else {
				failedCount := countFailedMessages(remainingMessages)
				b.metric.IncrementTotalUnprocessedMessagesCounter(failedCount)
				b.metric.IncrementTotalProcessedMessagesCounter(int64(len(remainingMessages)) - failedCount)
			}

			if consumeErr != nil && b.retryEnabled {
				cronsumerMessages := make([]kcronsumer.Message, 0, len(remainingMessages))
				if b.transactionalRetry {
					for i := range remainingMessages {
						cronsumerMessages = append(cronsumerMessages, remainingMessages[i].toRetryableMessage(b.retryTopic, consumeErr))
					}
				} else {
					for i := range remainingMessages {
						if remainingMessages[i].IsFailed {
							cronsumerMessages = append(cronsumerMessages, remainingMessages[i].toRetryableMessage(b.retryTopic, consumeErr))
						}
					}
				}

				if err := b.retryWithBackoff(cronsumerMessages...); err != nil {
					errorMsg := fmt.Sprintf(
						"Error producing messages to exception/retry topic: %s. Error: %s", b.retryTopic, err.Error())
					b.logger.Error(errorMsg)
					panic(errorMsg)
				}
			}
		}
	}

	if consumeErr == nil {
		// dead-lettered messages were counted as unprocessed above
		b.metric.IncrementTotalProcessedMessagesCounter(int64(len(chunkMessages) - deadLettered))
	}
}
