//! User-task-family appliers.

use crate::event::Event;
use crate::state::types::*;

pub(super) fn apply_user_task(state: &mut State, event: &Event) {
    match event {
        Event::UserTaskTransitionDeferred {
            user_task_key,
            pending,
            ..
        } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                task.pending = Some(pending.clone());
            }
            state.resync_live_user_task(*user_task_key);
        }

        Event::UserTaskCorrectionsApplied {
            user_task_key,
            corrections,
            ..
        } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                if let Some(pending) = task.pending.as_mut() {
                    pending.corrections.merge(corrections);
                }
            }
        }

        Event::UserTaskTransitionResolved { user_task_key, .. } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                task.pending = None;
            }
            state.resync_live_user_task(*user_task_key);
        }

        Event::UserTaskCreated {
            user_task_key,
            instance_key,
            element_instance_key,
            element_id,
            created_at,
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            form_key,
            external_form_reference,
        } => {
            // A creation timestamp is always real, even at engine clock 0.
            record_assignee(state, Some(*created_at), assignee.as_deref());
            state.put_user_task(UserTask {
                key: *user_task_key,
                instance_key: *instance_key,
                element_instance_key: *element_instance_key,
                element_id: element_id.clone(),
                state: UserTaskState::Created,
                assignee: assignee.clone(),
                candidate_groups: candidate_groups.clone(),
                candidate_users: candidate_users.clone(),
                due_date: due_date.clone(),
                follow_up_date: follow_up_date.clone(),
                priority: *priority,
                form_key: *form_key,
                external_form_reference: external_form_reference.clone(),
                created_at: *created_at,
                pending: None,
                terminal_at: None,
            });
        }

        Event::UserTaskAssigned {
            user_task_key,
            assignee,
            assigned_at,
            ..
        } => {
            // A legacy assignment journalled before `assigned_at` existed
            // decodes it as 0: that alone is untimed (#3357).
            record_assignee(
                state,
                (*assigned_at != 0).then_some(*assigned_at),
                assignee.as_deref(),
            );
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                task.assignee = assignee.clone();
            }
        }

        Event::UserTaskUpdated {
            user_task_key,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            ..
        } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                if let Some(groups) = candidate_groups {
                    task.candidate_groups = groups.clone();
                }
                if let Some(users) = candidate_users {
                    task.candidate_users = users.clone();
                }
                if let Some(due) = due_date {
                    task.due_date = due.clone();
                }
                if let Some(follow_up) = follow_up_date {
                    task.follow_up_date = follow_up.clone();
                }
                if let Some(p) = priority {
                    task.priority = *p;
                }
            }
        }

        Event::UserTaskCompleted {
            user_task_key,
            completed_at,
            ..
        } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                task.state = UserTaskState::Completed;
                stamp_terminal_at(task, *completed_at);
            }
            state.resync_live_user_task(*user_task_key);
        }

        Event::UserTaskCanceled {
            user_task_key,
            canceled_at,
            ..
        } => {
            if let Some(task) = state.user_tasks.get_mut(user_task_key) {
                task.state = UserTaskState::Canceled;
                stamp_terminal_at(task, *canceled_at);
                // A cancelled task has no in-flight transition: its listener job
                // (if any) was cancelled with the instance's other jobs. Clearing
                // pending keeps replay from reconstructing a terminal task with a
                // permanently unresolved transition. No-op for listener-free tasks
                // (pending is already None), so the journal stays byte-identical.
                task.pending = None;
            }
            state.resync_live_user_task(*user_task_key);
        }
        _ => unreachable!(),
    }
}

/// Records the first known terminal instant of a user task (#3026). A replayed
/// or repeated terminal event never moves it, and a pre-field record (`0`,
/// unknown) leaves it unset.
fn stamp_terminal_at(task: &mut UserTask, at: u64) {
    if task.terminal_at.is_none() && at != 0 {
        task.terminal_at = Some(at);
    }
}

/// #3278: an assignment is a task-user (TU) sighting in the usage ledger.
fn record_assignee(state: &mut State, at: Option<u64>, assignee: Option<&str>) {
    if let Some(user) = assignee.filter(|a| !a.is_empty()) {
        crate::state::usage::fold(
            state,
            at,
            crate::cluster_vars::DEFAULT_TENANT,
            crate::state::usage::UsageRecord::Assignee(user.to_string()),
        );
    }
}
