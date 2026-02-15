class EventStore {
  constructor() {
    if (EventStore.instance) {
      return EventStore.instance;
    }

    this.events = [];
    this.eventIdSet = new Set();
    EventStore.instance = this;
  }

  static getInstance() {
    if (!EventStore.instance) {
      EventStore.instance = new EventStore();
    }
    return EventStore.instance;
  }

  addEvent(event) {
    if (this.eventIdSet.has(event.eventId)) {
      return false; // Event already exists (idempotency)
    }

    this.events.push(event);
    this.eventIdSet.add(event.eventId);
    return true;
  }

  hasEvent(eventId) {
    return this.eventIdSet.has(eventId);
  }

  getAllEvents() {
    return [...this.events];
  }

  getEventCount() {
    return this.events.length;
  }

  clear() {
    this.events = [];
    this.eventIdSet.clear();
  }
}

module.exports = EventStore;
