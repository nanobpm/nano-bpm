/**
 * Hands a probe the next answered create of a running load, so that measuring
 * adds no creates of its own.
 */
export function newestCreate() {
  let waiting = null;
  let ended = false;
  const hand = (create) => {
    waiting?.(create);
    waiting = null;
  };
  return {
    /** The load got an answer; dropped unless a probe waits. */
    answered: hand,
    /** The next answered create, or null when the load ends first. */
    next: () => (ended ? Promise.resolve(null) : new Promise((done) => (waiting = done))),
    end() {
      ended = true;
      hand(null);
    },
  };
}
