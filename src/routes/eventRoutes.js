const express = require('express');
const { validateEventPayload, createUserEvent } = require('../utils/eventValidator');

function createEventRoutes(kafkaProducer, eventStore) {
  const router = express.Router();

  /**
   * POST /events/generate
   * Generates and publishes a new UserEvent to Kafka
   */
  router.post('/generate', async (req, res) => {
    try {
      // Validate request body
      const validationErrors = validateEventPayload(req.body);
      if (validationErrors.length > 0) {
        return res.status(400).json({
          error: 'Validation failed',
          details: validationErrors,
        });
      }

      // Create the user event
      const userEvent = createUserEvent(req.body);

      // Publish to Kafka
      await kafkaProducer.publishEvent(userEvent);

      // Return success response
      res.status(201).json({
        message: 'Event generated and published successfully',
        eventId: userEvent.eventId,
        userId: userEvent.userId,
        eventType: userEvent.eventType,
        timestamp: userEvent.timestamp,
      });
    } catch (error) {
      console.error('Error generating event:', error);
      res.status(500).json({
        error: 'Failed to generate event',
        message: error.message,
      });
    }
  });

  /**
   * GET /events/processed
   * Retrieves all processed events from the in-memory store
   */
  router.get('/processed', (req, res) => {
    try {
      const events = eventStore.getAllEvents();
      
      // Return only relevant fields
      const processedEvents = events.map(event => ({
        eventId: event.eventId,
        userId: event.userId,
        eventType: event.eventType,
        timestamp: event.timestamp,
        payload: event.payload,
      }));

      res.status(200).json({
        count: processedEvents.length,
        events: processedEvents,
      });
    } catch (error) {
      console.error('Error retrieving processed events:', error);
      res.status(500).json({
        error: 'Failed to retrieve processed events',
        message: error.message,
      });
    }
  });

  return router;
}

module.exports = createEventRoutes;
