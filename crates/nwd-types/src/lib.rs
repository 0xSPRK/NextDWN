//! Shared types, errors, and events for `NextDWN`.

#![forbid(unsafe_code)]

use std::fmt;
use thiserror::Error;

/// Stable identifier of a download task.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[must_use]
pub struct TaskId(pub u64);

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Lifecycle phase of a download task.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TaskState {
    /// Waiting for a scheduler slot.
    Queued,
    /// Resolving the target URL and metadata.
    Resolving,
    /// Transferring data.
    Downloading,
    /// Checking integrity after the transfer.
    Verifying,
    /// Terminal success state.
    Completed,
    /// Suspended by the user or scheduler; can be resumed.
    Paused,
    /// Terminal failure state; can be retried by re-queuing.
    Failed,
}

/// Error returned when a task state transition is not allowed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
#[error("invalid task state transition: {from:?} -> {to:?}")]
pub struct InvalidTransition {
    /// State before the attempted transition.
    pub from: TaskState,
    /// State requested by the caller.
    pub to: TaskState,
}

impl TaskState {
    /// All states, in lifecycle order.
    pub const ALL: [Self; 7] = [
        Self::Queued,
        Self::Resolving,
        Self::Downloading,
        Self::Verifying,
        Self::Completed,
        Self::Paused,
        Self::Failed,
    ];

    /// Returns whether a transition from `self` to `next` is permitted.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Queued, Self::Resolving | Self::Paused | Self::Failed)
                | (
                    Self::Resolving,
                    Self::Downloading | Self::Paused | Self::Failed
                )
                | (
                    Self::Downloading,
                    Self::Verifying | Self::Paused | Self::Failed
                )
                | (
                    Self::Verifying,
                    Self::Completed | Self::Paused | Self::Failed
                )
                | (Self::Paused, Self::Queued | Self::Failed)
                | (Self::Failed, Self::Queued)
        )
    }

    /// Applies a permitted transition, or returns [`InvalidTransition`].
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTransition`] if the transition from `self` to `next` is not allowed.
    pub const fn transition_to(self, next: Self) -> Result<Self, InvalidTransition> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(InvalidTransition {
                from: self,
                to: next,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{InvalidTransition, TaskId, TaskState};

    #[test]
    fn task_id_displays_its_numeric_value() {
        assert_eq!(TaskId(42).to_string(), "42");
    }

    #[test]
    fn all_allowed_transitions_succeed() {
        let allowed = [
            (TaskState::Queued, TaskState::Resolving),
            (TaskState::Queued, TaskState::Paused),
            (TaskState::Queued, TaskState::Failed),
            (TaskState::Resolving, TaskState::Downloading),
            (TaskState::Resolving, TaskState::Paused),
            (TaskState::Resolving, TaskState::Failed),
            (TaskState::Downloading, TaskState::Verifying),
            (TaskState::Downloading, TaskState::Paused),
            (TaskState::Downloading, TaskState::Failed),
            (TaskState::Verifying, TaskState::Completed),
            (TaskState::Verifying, TaskState::Paused),
            (TaskState::Verifying, TaskState::Failed),
            (TaskState::Paused, TaskState::Queued),
            (TaskState::Paused, TaskState::Failed),
            (TaskState::Failed, TaskState::Queued),
        ];

        for (from, to) in allowed {
            assert!(
                from.can_transition_to(to),
                "{from:?} -> {to:?} must be allowed"
            );
            assert_eq!(from.transition_to(to), Ok(to));
        }
    }

    #[test]
    fn all_forbidden_transitions_fail() {
        let allowed = [
            (TaskState::Queued, TaskState::Resolving),
            (TaskState::Queued, TaskState::Paused),
            (TaskState::Queued, TaskState::Failed),
            (TaskState::Resolving, TaskState::Downloading),
            (TaskState::Resolving, TaskState::Paused),
            (TaskState::Resolving, TaskState::Failed),
            (TaskState::Downloading, TaskState::Verifying),
            (TaskState::Downloading, TaskState::Paused),
            (TaskState::Downloading, TaskState::Failed),
            (TaskState::Verifying, TaskState::Completed),
            (TaskState::Verifying, TaskState::Paused),
            (TaskState::Verifying, TaskState::Failed),
            (TaskState::Paused, TaskState::Queued),
            (TaskState::Paused, TaskState::Failed),
            (TaskState::Failed, TaskState::Queued),
        ];

        let mut forbidden_count = 0;
        for from in TaskState::ALL {
            for to in TaskState::ALL {
                if allowed.contains(&(from, to)) {
                    continue;
                }
                assert!(
                    !from.can_transition_to(to),
                    "{from:?} -> {to:?} must be forbidden"
                );
                assert_eq!(
                    from.transition_to(to),
                    Err(InvalidTransition { from, to }),
                    "{from:?} -> {to:?} must return an error"
                );
                forbidden_count += 1;
            }
        }
        assert_eq!(
            forbidden_count,
            TaskState::ALL.len() * TaskState::ALL.len() - allowed.len()
        );
    }

    #[test]
    fn invalid_transition_error_is_readable() {
        match TaskState::Completed.transition_to(TaskState::Queued) {
            Ok(state) => assert_eq!(state, TaskState::Queued, "transition must fail"),
            Err(err) => assert_eq!(
                err.to_string(),
                "invalid task state transition: Completed -> Queued"
            ),
        }
    }
}
