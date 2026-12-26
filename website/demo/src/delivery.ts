import { dispatchRound, type BojtosSession } from '@nanobpm/bojtos-kit';
import { VIDEO, makeVideoWorkers, type VideoDraft, makeReviewWorkers, makeShipWorkers, REVIEW_ANSWERS, SCENARIOS, SHIP_ANSWERS, SHIP_SIGNALS, SHIP_START } from './scenarios';

export type Project = 'review' | 'ship' | 'publish-video';
export type VideoDecision = {decision: 'upload' | 'save' | 'redo'; thumbnail: string; feedback?: string};
export type Decision = 'fix' | 'ship' | VideoDecision;

export function model(project: Project) {
  return SCENARIOS.find(s => s.id === project)!.bpmn;
}

// The same compiled models and scripted workers as the explorer. Unlike the
// autoplay driver, the controller pauses at real user tasks until the visitor
// supplies the decision. The UI only controls pacing, never the next node.
export function delivery(session: BojtosSession, project: Project) {
  const release = project === 'ship';
  const [id] = session.deploy(model(project)).processIds;
  const video = project === 'publish-video';
  let draft: VideoDraft | undefined;
  let choice: VideoDecision | undefined;
  const events = [video ? 'Started the sample recording' : 'You dispatched the delivery graph'];
  const log = (_: string, text: string) => { events.push(text); };
  const workers = video ? makeVideoWorkers(log, value => { draft = value; })
    : (release ? makeShipWorkers : makeReviewWorkers)(log);
  const input = video ? {videoPath: VIDEO} : release ? SHIP_START : {};
  let snapshot = session.createInstance(id, JSON.stringify(input));
  let accepted = false;
  const published: Record<string,number> = {};
  const seen = new Set<string>();
  let rounds = 0;
  function state() {
    const active = snapshot.activeElementIds;
    active.forEach(key => seen.add(key));
    return { active, draft, choice, jobs: snapshot.jobs, incidents: snapshot.incidentElementIds, seen: [...seen], events: [...events], accepted,
      waiting: snapshot.userTasks.some(t => t.state === 'Created'),
      done: snapshot.completedInstances > 0 };
  }
  async function advance(answer?: Decision) {
    if (++rounds > 60) throw Error('Run did not settle');
    const task = snapshot.userTasks.find(t => t.state === 'Created');
    const signal = release && Object.entries(SHIP_SIGNALS).find(([key]) => snapshot.activeElementIds.includes(key));
    if (task) {
      if (!answer) throw Error('Decision required');
      if (typeof answer === 'object') {
        if (!video) throw Error('Unexpected video review');
        choice = answer;
        events.push(answer.decision === 'redo' ? `Revision requested: ${answer.feedback}`
          : answer.decision === 'save' ? 'Save description only' : `Private upload with thumbnail ${answer.thumbnail}`);
        snapshot = session.completeUserTask(task.key, JSON.stringify(answer));
      } else {
        if (video) throw Error('Video review required');
        accepted = answer === 'ship';
        const fix = (release ? SHIP_ANSWERS : REVIEW_ANSWERS)[0];
        events.push(accepted ? 'You accepted the remaining risk' : fix.log);
        snapshot = session.completeUserTask(task.key, JSON.stringify(accepted ? {decision: answer} : fix.vars));
      }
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
