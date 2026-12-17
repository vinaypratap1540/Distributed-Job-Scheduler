/** State pattern: the single place that defines which status changes are legal. */
export const Status = Object.freeze({
  PENDING: 'PENDING',
  QUEUED: 'QUEUED',
  RUNNING: 'RUNNING',
  SUCCEEDED: 'SUCCEEDED',
  DEAD: 'DEAD',
  CANCELLED: 'CANCELLED',
});

const transitions = {
  PENDING: ['QUEUED', 'CANCELLED'],
  QUEUED: ['RUNNING', 'CANCELLED'],
  RUNNING: ['SUCCEEDED', 'PENDING', 'DEAD', 'CANCELLED'],
  DEAD: ['PENDING'], // manual replay from the dead letter queue
  SUCCEEDED: [],
  CANCELLED: [],
};

export function assertTransition(from, to) {
  if (!transitions[from]?.includes(to)) {
    throw new Error(`Illegal job transition: ${from} -> ${to}`);
  }
  return to;
}
