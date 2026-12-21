import { dispatchRound, type BojtosSession } from '@nanobpm/bojtos-kit';
import { makeReviewWorkers, makeShipWorkers, REVIEW_ANSWERS, SCENARIOS, SHIP_ANSWERS, SHIP_SIGNALS, SHIP_START } from './scenarios';

export type Project = 'review' | 'ship';
export type Decision = 'fix' | 'ship';

export function model(project: Project) {
  return SCENARIOS.find(s => s.id === project)!.bpmn;
}

// The same compiled models and scripted workers as the explorer. Unlike the
// autoplay driver, the controller pauses at real user tasks until the visitor
// supplies the decision. The UI only controls pacing, never the next node.
export function delivery(session: BojtosSession, project: Project) {
  const release = project === 'ship';
  const [id] = session.deploy(model(project)).processIds;
  const events = ['You dispatched the delivery graph'];
  const workers = (release ? makeShipWorkers : makeReviewWorkers)((_, text) => events.push(text));
  let snapshot = session.createInstance(id, JSON.stringify(release ? SHIP_START : {}));
  let accepted = false;
  const published: Record<string,number> = {};
  const seen = new Set<string>();
  let rounds = 0;
  function state() {
    const active = snapshot.activeElementIds;
    active.forEach(key => seen.add(key));
    return { active, jobs: snapshot.jobs, incidents: snapshot.incidentElementIds, seen: [...seen], events: [...events], accepted,
      waiting: snapshot.userTasks.some(t => t.state === 'Created'),
      done: snapshot.completedInstances > 0 };
  }
  async function advance(answer?: Decision) {
    if (++rounds > 60) throw Error('Run did not settle');
    const task = snapshot.userTasks.find(t => t.state === 'Created');
    const signal = release && Object.entries(SHIP_SIGNALS).find(([key]) => snapshot.activeElementIds.includes(key));
    if (task) {
      if (!answer) throw Error('Decision required');
      accepted = answer === 'ship';
      const fix = (release ? SHIP_ANSWERS : REVIEW_ANSWERS)[0];
      events.push(accepted ? 'You accepted the remaining risk' : fix.log);
      snapshot = session.completeUserTask(task.key, JSON.stringify(accepted ? {decision: answer} : fix.vars));
    } else if (signal) {
      const [key, info] = signal;
      const index = published[key] ?? 0;
      published[key] = index + 1;
      events.push(info.logs[Math.min(index,info.logs.length-1)]);
      snapshot = session.correlateMessage(info.message,info.key,'{}');
    } else {
      snapshot = (await dispatchRound(session,workers)).snapshot;
    }
    return state();
  }
  return {state, advance};
}
