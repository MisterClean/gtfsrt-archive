//! Only one operation can own the collector journal. Let a live reservation
//! pass queued work, but never interrupt a commit or starve completed responses.
use std::sync::{Condvar, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Work {
    Reserve,
    Regular,
}

const BURST: usize = 8;

#[derive(Default)]
struct State {
    busy: bool,
    reservations: usize,
    regular: usize,
    streak: usize,
}

impl State {
    fn next(&self) -> Work {
        if self.reservations > 0 && (self.regular == 0 || self.streak < BURST) {
            Work::Reserve
        } else {
            Work::Regular
        }
    }
}

#[derive(Default)]
pub(super) struct Queue {
    state: Mutex<State>,
    changed: Condvar,
}

pub(super) struct Turn<'a>(&'a Queue);

impl Queue {
    // Only spawn_blocking threads wait here. The queue mutex never spans I/O.
    pub fn enter(&self, work: Work) -> Turn<'_> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match work {
            Work::Reserve => state.reservations += 1,
            Work::Regular => state.regular += 1,
        }
        state = self
            .changed
            .wait_while(state, |s| s.busy || s.next() != work)
            .unwrap_or_else(|e| e.into_inner());
        state.busy = true;
        match work {
            Work::Reserve => {
                state.reservations -= 1;
                state.streak = (state.streak + 1).min(BURST);
            }
            Work::Regular => {
                state.regular -= 1;
                state.streak = 0;
            }
        }
        Turn(self)
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner()).busy = false;
        self.0.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn reservations_overtake_a_queued_write_for_one_bounded_burst() {
        let queue = Queue::default();
        let (send, receive) = mpsc::channel();
        thread::scope(|scope| {
            let first = queue.enter(Work::Regular);
            for work in
                std::iter::once(Work::Regular).chain(std::iter::repeat_n(Work::Reserve, BURST + 1))
            {
                let send = send.clone();
                let queue = &queue;
                scope.spawn(move || {
                    let _turn = queue.enter(work);
                    send.send(work).unwrap();
                });
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let state = queue.state.lock().unwrap();
                if state.regular == 1 && state.reservations == BURST + 1 {
                    break;
                }
                drop(state);
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            drop(first);
        });
        drop(send);
        let order: Vec<_> = receive.into_iter().collect();
        assert_eq!(order[..BURST], [Work::Reserve; BURST]);
        assert_eq!(order[BURST..], [Work::Regular, Work::Reserve]);
    }
}
