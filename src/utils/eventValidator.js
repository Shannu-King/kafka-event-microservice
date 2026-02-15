const { v4: uuidv4 } = require('uuid');

const VALID_EVENT_TYPES = ['LOGIN', 'LOGOUT', 'PRODUCT_VIEW'];

function validateEventPayload(body) {
  const errors = [];

  if (!body.userId || typeof body.userId !== 'string' || body.userId.trim() === '') {
    errors.push('userId is required and must be a non-empty string');
  }

  if (!body.eventType || typeof body.eventType !== 'string') {
    errors.push('eventType is required and must be a string');
  } else if (!VALID_EVENT_TYPES.includes(body.eventType)) {
    errors.push(`eventType must be one of: ${VALID_EVENT_TYPES.join(', ')}`);
  }

  if (body.payload !== undefined && typeof body.payload !== 'object') {
    errors.push('payload must be an object');
  }

  return errors;
}

function createUserEvent(body) {
  return {
    eventId: uuidv4(),
    userId: body.userId.trim(),
    eventType: body.eventType,
    timestamp: new Date().toISOString(),
    payload: body.payload || {},
  };
}

module.exports = {
  validateEventPayload,
  createUserEvent,
  VALID_EVENT_TYPES,
};
