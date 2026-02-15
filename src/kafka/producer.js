const { Kafka, logLevel } = require('kafkajs');

class KafkaProducer {
  constructor() {
    this.kafka = new Kafka({
      clientId: process.env.KAFKA_CLIENT_ID || 'event-microservice',
      brokers: [process.env.KAFKA_BROKER || 'localhost:9093'],
      logLevel: logLevel.ERROR,
      retry: {
        initialRetryTime: 100,
        retries: parseInt(process.env.KAFKA_PRODUCER_MAX_RETRIES) || 5,
        maxRetryTime: parseInt(process.env.KAFKA_PRODUCER_RETRY_TIMEOUT) || 30000,
        multiplier: 2,
      },
    });

    this.producer = this.kafka.producer({
      allowAutoTopicCreation: true,
      transactionTimeout: 30000,
    });

    this.isConnected = false;
    this.topic = process.env.KAFKA_TOPIC || 'user-activity-events';
  }

  async connect() {
    try {
      await this.producer.connect();
      this.isConnected = true;
      console.log('✅ Kafka Producer connected successfully');
    } catch (error) {
      console.error('❌ Failed to connect Kafka Producer:', error.message);
      throw error;
    }
  }

  async publishEvent(event) {
    if (!this.isConnected) {
      throw new Error('Kafka Producer is not connected');
    }

    try {
      const message = {
        key: event.userId,
        value: JSON.stringify(event),
        headers: {
          eventType: event.eventType,
        },
      };

      const result = await this.producer.send({
        topic: this.topic,
        messages: [message],
      });

      console.log(`✅ Event published: ${event.eventId} | Type: ${event.eventType} | User: ${event.userId}`);
      return result;
    } catch (error) {
      console.error(`❌ Failed to publish event ${event.eventId}:`, error.message);
      throw error;
    }
  }

  async disconnect() {
    if (this.isConnected) {
      await this.producer.disconnect();
      this.isConnected = false;
      console.log('Kafka Producer disconnected');
    }
  }
}

module.exports = KafkaProducer;
