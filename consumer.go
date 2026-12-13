package kafka

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/segmentio/kafka-go"

	kcronsumer "github.com/Trendyol/kafka-cronsumer/pkg/kafka"
)

type consumer struct {
	*base

	consumeFn func(*Message) error
}

func (c *consumer) Pause() {
	c.base.Pause()
}

func (c *consumer) Resume() {
	c.base.Resume()
}

func newSingleConsumer(cfg *ConsumerConfig) (Consumer, error) {
	consumerBase, err := newBase(cfg, cfg.Concurrency)
	if err != nil {
		return nil, err
	}

	c := consumer{
		base:      consumerBase,
		consumeFn: cfg.ConsumeFn,
	}

	if cfg.RetryEnabled {
		c.base.setupCronsumer(cfg, c.runKonsumerFn)
	}

	if cfg.APIEnabled {
		c.base.setupAPI(cfg, c.metric)
	}

	return &c, nil
}

func (c *consumer) runKonsumerFn(message kcronsumer.Message) error {
	msg := toMessage(message)

	consumeErr := c.consumeFn(msg)
	// Without a dead letter producer, message follows the normal retry flow
	if consumeErr == nil || !msg.SendDirectToDeadLetter || c.deadLetterProducer == nil {
		return consumeErr
	}

	if err := c.sendToDeadLetterWithBackoff(msg.toDeadLetterMessage(consumeErr)); err != nil {
		c.logger.Errorf("Error producing retried message to dead letter topic, message will be retried. Error: %s", err.Error())
		return consumeErr
	}

	return nil
}

func (c *consumer) GetMetricCollectors() []prometheus.Collector {
	return c.base.GetMetricCollectors()
}

func (c *consumer) Consume() {
	go c.subprocesses.Start()

	c.wg.Add(1)
	go c.startConsume()

	c.setupConcurrentWorkers()

	c.wg.Add(1)
	go c.startBatch()
}

func (c *consumer) startBatch() {
	defer c.wg.Done()

	flushTimer := time.NewTimer(c.messageGroupDuration)
	defer flushTimer.Stop()

	messages := make([]*Message, 0, c.concurrency)
	commitMessages := make([]kafka.Message, 0, c.concurrency)
	skipped := skippedMessages{}

	flushBatch := func(reason string) {
		if len(messages) == 0 && len(skipped) == 0 {
			return
		}

		commitMessages = skipped.drainInto(commitMessages)
		c.consume(&messages, &commitMessages)

		c.logger.Debugf("[singleConsumer] Flushed batch, reason=%s", reason)

		// After flushing, we always reset the timer
		// But first we need to stop it and drain any event that might be pending
		if !flushTimer.Stop() {
			drainTimer(flushTimer)
		}

		// Now reset to start a new "rolling" interval
		flushTimer.Reset(c.messageGroupDuration)
	}

	for {
		select {
		case <-flushTimer.C:
			flushBatch("time-based (rolling timer)")
		case msg, ok := <-c.incomingMessageStream:
			if !ok {
				flushBatch("channel-closed (final flush)")
				close(c.singleConsumingStream)
				close(c.messageProcessedStream)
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
					flushTimer.Reset(c.messageGroupDuration)
				}
				skipped.add(msg.kafkaMessage)
				continue
			}

			messages = append(messages, msg.message)
			commitMessages = append(commitMessages, *msg.kafkaMessage)

			if len(messages) == c.concurrency {
				flushBatch("message-count-limit")
			} else {
				// Rolling timer logic: reset the timer each time we get a new message
				// Because we "stop" it, we might need to drain the channel
				if !flushTimer.Stop() {
					drainTimer(flushTimer)
				}
				flushTimer.Reset(c.messageGroupDuration)
			}
		}
	}
}

func (c *consumer) setupConcurrentWorkers() {
	for i := 0; i < c.concurrency; i++ {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			for message := range c.singleConsumingStream {
				c.process(message)
				c.messageProcessedStream <- struct{}{}
			}
		}()
	}
}

func (c *consumer) consume(messages *[]*Message, commitMessages *[]kafka.Message) {
	messageList := *messages

	// Send the messages to process
	for _, message := range messageList {
		c.singleConsumingStream <- message
	}

	// Wait the messages to be processed
	for range messageList {
		<-c.messageProcessedStream
	}

	if err := c.r.CommitMessages(*commitMessages); err != nil {
		c.logger.Errorf("Commit Error %s,", err.Error())
	}

	// Clearing resources
	*commitMessages = (*commitMessages)[:0]
	*messages = (*messages)[:0]
}

func (c *consumer) process(message *Message) {
	c.metric.observeMessageQueueLatency(message, c.consumerGroup, time.Now())
	consumeErr := c.consumeFn(message)

	if consumeErr != nil {
		if message.SendDirectToDeadLetter {
			if err := c.sendToDeadLetterWithBackoff(message.toDeadLetterMessage(consumeErr)); err != nil {
				errorMessage := fmt.Sprintf(
					"Error producing message %s to dead letter topic. Error: %s",
					string(message.Value), err.Error())
				c.logger.Error(errorMessage)
				panic(err.Error())
			}

			c.metric.IncrementTotalUnprocessedMessagesCounter(1)
			return
		}

		if c.transactionalRetry {
			c.logger.Warnf("Consume Function Err %s, Message will be retried", consumeErr.Error())
			// Try to process same message again
			if consumeErr = c.consumeFn(message); consumeErr != nil {
				c.logger.Warnf("Consume Function Again Err %s, message is sending to exception/retry topic %s", consumeErr.Error(), c.retryTopic)
				c.metric.IncrementTotalUnprocessedMessagesCounter(1)
			}
		} else {
			c.metric.IncrementTotalUnprocessedMessagesCounter(1)
		}
	}

	if consumeErr != nil && c.retryEnabled {
		retryableMsg := message.toRetryableMessage(c.retryTopic, consumeErr)
		if err := c.retryWithBackoff(retryableMsg); err != nil {
			errorMessage := fmt.Sprintf(
				"Error producing message %s to exception/retry topic %s. Error: %s",
				string(message.Value), c.retryTopic, err.Error())
			c.logger.Error(errorMessage)
			panic(err.Error())
		}
	}

	if consumeErr == nil {
		c.metric.IncrementTotalProcessedMessagesCounter(1)
	}
}
