package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"

	"github.com/LivanaKi/docflow/internal/domain"
)

type Publisher struct {
	writer *kafka.Writer
}

func NewPublisher(brokers []string) *Publisher {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		Async:                  false,
		AllowAutoTopicCreation: true,
	}

	return &Publisher{
		writer: writer,
	}
}

func (p *Publisher) Publish(
	ctx context.Context,
	messages []domain.OutboxMessage,
) error {
	if len(messages) == 0 {
		return nil
	}

	kafkaMessages := make([]kafka.Message, 0, len(messages))

	for _, message := range messages {
		kafkaMessages = append(kafkaMessages, kafka.Message{
			Topic: message.Topic,
			Key:   []byte(message.Key),
			Value: message.Payload,
		})
	}

	return p.writer.WriteMessages(ctx, kafkaMessages...)
}

func (p *Publisher) Close() error {
	return p.writer.Close()
}
