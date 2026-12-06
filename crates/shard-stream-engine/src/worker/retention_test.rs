//! Per-instance controls inside real test worker ownership, never global state.

use std::sync::{Condvar, Mutex};
use std::time::Duration;

#[derive(Debug, Default)]
struct State {
    pause_sync: bool,
    sync_entered: bool,
    pause_join: bool,
    join_entered: bool,
    panic_sync: bool,
}

#[derive(Debug)]
pub(crate) struct Control {
    state: Mutex<State>,
    changed: Condvar,
}

impl Control {
    pub(crate) fn new(pause_join: bool, panic_sync: bool) -> Self {
        Self {
            state: Mutex::new(State {
                pause_sync: true,
                pause_join,
                panic_sync,
                ..State::default()
            }),
            changed: Condvar::new(),
        }
    }

    pub(super) fn before_sync(&self) {
        let mut state = self.state.lock().expect("owned fixture sync control");
        state.sync_entered = true;
        self.changed.notify_all();
        while state.pause_sync {
            state = self
                .changed
                .wait(state)
                .expect("owned fixture physical sync wait");
        }
        let panic_sync = state.panic_sync;
        drop(state);
        assert!(
            !panic_sync,
            "owned fixture actual sync worker unwind before native sync"
        );
    }

    pub(super) fn joined(&self) {
        let mut state = self.state.lock().expect("owned fixture borrow control");
        state.join_entered = true;
        self.changed.notify_all();
        while state.pause_join {
            state = self
                .changed
                .wait(state)
                .expect("owned fixture actual borrowed worker wait");
        }
    }

    pub(crate) fn wait(&self, joined: bool) {
        let state = self.state.lock().expect("owned fixture stage observation");
        let (state, timed) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(10), |state| {
                if joined {
                    !state.join_entered
                } else {
                    !state.sync_entered
                }
            })
            .expect("owned fixture bounded stage wait");
        assert!(
            !timed.timed_out(),
            "actual worker never reached the expected fixture stage"
        );
        assert!(if joined {
            state.join_entered
        } else {
            state.sync_entered
        });
    }

    pub(crate) fn has_joined(&self) -> bool {
        self.state
            .lock()
            .expect("owned fixture join observation")
            .join_entered
    }

    pub(crate) fn release_sync(&self) {
        self.state
            .lock()
            .expect("owned fixture sync release")
            .pause_sync = false;
        self.changed.notify_all();
    }

    pub(crate) fn release_all(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pause_sync = false;
        state.pause_join = false;
        self.changed.notify_all();
    }
}
