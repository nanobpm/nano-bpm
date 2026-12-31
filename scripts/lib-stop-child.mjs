/** Kills `child` and waits until it is gone, also when it already is. */
export async function stopChild(child) {
  // A child ended by a signal has no exit code, and its `exit` event is over.
  if (child.exitCode !== null || child.signalCode !== null) return;
  await new Promise((done) => {
    child.once("exit", done);
    child.kill("SIGKILL");
  });
}
