//! Aggregates warnings that can fire on every request, such as a service with no
//! available replica. Per worker, the first warning for an event and key in each window
//! is logged; later ones are counted and reported with the next one that is logged.

use std::{
    cell::RefCell,
    collections::HashMap,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(10);
/// Distinct event and key pairs tracked per worker; beyond it, warnings are not grouped.
const MAX_TRACKED: usize = 4_096;

thread_local! {
    static WARNINGS: RefCell<RepeatGate> = RefCell::new(RepeatGate::default());
}

/// Whether to log this occurrence of `event` for `key` on this worker, and how many
/// occurrences were held back since the last one logged.
pub fn admit(event: &'static str, key: &str) -> Option<u64> {
    WARNINGS.with_borrow_mut(|gate| gate.admit(event, key, Instant::now()))
}

#[derive(Default)]
struct RepeatGate {
    windows: HashMap<(&'static str, Box<str>), Window>,
}

struct Window {
    opened: Instant,
    held_back: u64,
}

impl RepeatGate {
    fn admit(&mut self, event: &'static str, key: &str, now: Instant) -> Option<u64> {
        if let Some(window) = self.windows.get_mut(&(event, Box::from(key))) {
            if now.saturating_duration_since(window.opened) < WINDOW {
                window.held_back += 1;
                return None;
            }
            let held_back = window.held_back;
            *window = Window {
                opened: now,
                held_back: 0,
            };
            return Some(held_back);
        }
        if self.windows.len() >= MAX_TRACKED {
            self.windows
                .retain(|_, window| now.saturating_duration_since(window.opened) < WINDOW);
        }
        if self.windows.len() < MAX_TRACKED {
            self.windows.insert(
                (event, Box::from(key)),
                Window {
                    opened: now,
                    held_back: 0,
                },
            );
        }
        Some(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_the_first_warning_per_window_and_counts_the_rest() {
        let mut gate = RepeatGate::default();
        let start = Instant::now();
        assert_eq!(gate.admit("proxy.no_upstream", "orders", start), Some(0));
        for _ in 0..5 {
            assert_eq!(gate.admit("proxy.no_upstream", "orders", start), None);
        }
        // Other keys and events have their own windows.
        assert_eq!(gate.admit("proxy.no_upstream", "refunds", start), Some(0));
        assert_eq!(
            gate.admit("proxy.upstream_failed", "orders", start),
            Some(0)
        );
        let later = start + WINDOW;
        assert_eq!(gate.admit("proxy.no_upstream", "orders", later), Some(5));
        assert_eq!(gate.admit("proxy.no_upstream", "orders", later), None);
    }

    #[test]
    fn tracks_a_bounded_number_of_keys() {
        let mut gate = RepeatGate::default();
        let start = Instant::now();
        for key in 0..MAX_TRACKED + 10 {
            assert_eq!(gate.admit("event", &key.to_string(), start), Some(0));
        }
        assert_eq!(gate.windows.len(), MAX_TRACKED);
        // Untracked keys are never held back.
        assert_eq!(
            gate.admit("event", &MAX_TRACKED.to_string(), start),
            Some(0)
        );
        // Expired windows make room again.
        assert_eq!(gate.admit("event", "new", start + WINDOW), Some(0));
        assert_eq!(gate.windows.len(), 1);
    }
}
