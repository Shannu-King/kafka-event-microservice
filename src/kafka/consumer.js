const { Kafka, logLevel } = require('kafkajs');
const EventStore = require('../store/eventStore');

class KafkaConsumer {
  constructor() {
    this.kafka = new Kafka({
      clientId: process.env.KAFKA_CLIENT_ID || 'event-microservice',
      brokers: [process.env.KAFKA_BROKER || 'localhost:9093'],
      logLevel: logLevel.ERROR,
    });

    this.consumer = this.kafka.consumer({
      groupId: process.env.KAFKA_CONSUMER_GROUP || 'user-activity-consumer-group',
      sessionTimeout: parseInt(process.env.KAFKA_CONSUMER_SESSION_TIMEOUT) || 30000,
      heartbeatInterval: parseInt(process.env.KAFKA_CONSUMER_HEARTBEAT_INTERVAL) || 3000,
      retry: {
        retries: 5,
      },
    });

    this.eventStore = EventStore.getInstance();
    this.isConnected = false;
    this.topic = process.env.KAFKA_TOPIC || 'user-activity-events';
  }

  async connect() {
    try {
      await this.consumer.connect();
      this.isConnected = true;
      console.log('✅ Kafka Consumer connected successfully');
    } catch (error) {
      console.error('❌ Failed to connect Kafka Consumer:', error.message);
      throw error;
    }
  }

  async subscribe() {
    try {
      await this.consumer.subscribe({
        topic: this.topic,
        fromBeginning: true,
      });
      console.log(`✅ Subscribed to topic: ${this.topic}`);
    } catch (error) {
      console.error('❌ Failed to subscribe to topic:', error.message);
      throw error;
    }
  }

  async startConsuming() {
    try {
      await this.consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const event = JSON.parse(message.value.toString());
            
            // Idempotency check using eventId
            if (this.eventStore.hasEvent(event.eventId)) {
              console.log(`⚠️ Duplicate event detected (skipped): ${event.eventId}`);
              return;
            }

            // Log the event details
            console.log(`📩 Event received: ${event.eventId} | Type: ${event.eventType} | User: ${event.userId}`);

            // Store the event (idempotent operation)
            this.eventStore.addEvent(event);
            
            console.log(`✅ Event processed and stored: ${event.eventId}`);
          } catch (error) {
            console.error('❌ Error processing message:', error.message);
            
            // Log malformed message but don't crash
            if (error instanceof SyntaxError) {
              console.error('❌ Malformed JSON in message:', message.value.toString());
            }
          }
        },
      });

      console.log('✅ Kafka Consumer started and listening for messages...');
    } catch (error) {
      console.error('❌ Error in consumer run:', error.message);
      throw error;
    }
  }

  async disconnect() {
    if (this.isConnected) {
      await this.consumer.disconnect();
      this.isConnected = false;
      console.log('Kafka Consumer disconnected');
    }
  }
}

module.exports = KafkaConsumer;
