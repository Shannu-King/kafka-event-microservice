require('dotenv').config();
const express = require('express');
const KafkaProducer = require('./kafka/producer');
const KafkaConsumer = require('./kafka/consumer');
const EventStore = require('./store/eventStore');
const createEventRoutes = require('./routes/eventRoutes');

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware
app.use(express.json());

// Health check endpoint
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'healthy',
    service: 'kafka-event-microservice',
    timestamp: new Date().toISOString(),
  });
});

// Initialize Kafka and Event Store
let kafkaProducer;
let kafkaConsumer;
const eventStore = EventStore.getInstance();

async function initializeKafka() {
  try {
    // Initialize Producer
    kafkaProducer = new KafkaProducer();
    await kafkaProducer.connect();

    // Initialize Consumer
    kafkaConsumer = new KafkaConsumer();
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe();
    await kafkaConsumer.startConsuming();

    console.log('✅ Kafka Producer and Consumer initialized successfully');
  } catch (error) {
    console.error('❌ Failed to initialize Kafka:', error);
    process.exit(1);
  }
}

// Graceful shutdown
async function shutdown() {
  console.log('\nShutting down gracefully...');
  
  if (kafkaProducer) {
    await kafkaProducer.disconnect();
  }
  
  if (kafkaConsumer) {
    await kafkaConsumer.disconnect();
  }
  
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// Start server
async function startServer() {
  // Wait a bit for Kafka to be ready
  console.log('Waiting for Kafka to be ready...');
  await new Promise(resolve => setTimeout(resolve, 5000));

  await initializeKafka();

  // Mount routes after Kafka is initialized
  app.use('/events', createEventRoutes(kafkaProducer, eventStore));

  // 404 handler (after routes)
  app.use((req, res) => {
    res.status(404).json({
      error: 'Not Found',
      message: `Route ${req.method} ${req.path} not found`,
    });
  });

  // Error handler (last)
  app.use((err, req, res, next) => {
    console.error('Unhandled error:', err);
    res.status(500).json({
      error: 'Internal Server Error',
      message: err.message,
    });
  });

  app.listen(PORT, () => {
    console.log(`🚀 Server running on port ${PORT}`);
    console.log(`📊 Health check: http://localhost:${PORT}/health`);
    console.log(`📨 POST events: http://localhost:${PORT}/events/generate`);
    console.log(`📋 GET processed events: http://localhost:${PORT}/events/processed`);
  });
}

// Only start if not in test mode
if (require.main === module) {
  startServer().catch(error => {
    console.error('Failed to start server:', error);
    process.exit(1);
  });
}

module.exports = { app, initializeKafka, kafkaProducer, kafkaConsumer, eventStore };
