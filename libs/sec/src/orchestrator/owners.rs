//! Per-executor ownership with coordinated recall for topology changes.
//! A slot contains the actual resource, never a pointer into the driver.
//! Only the short synchronous visit borrows it. Suspended futures keep
//! their own inputs, so a blocked handler cannot block recall.
use concurrent_queue::ConcurrentQueue;
use smallvec::SmallVec;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

#[repr(align(64))]
struct Slot<T> {
    value: ConcurrentQueue<T>,
    returned: Notify,
}

struct Visit<'a, T> {
    slot: &'a Slot<T>,
    value: Option<T>,
}
impl<T> Drop for Visit<'_, T> {
    fn drop(&mut self) {
        // Single::push releases the initialized slot. Single::pop
        // acquires it before reading the next visit's value. There can
        // be no other producer while this visit owns the only value.
        assert!(self.slot.value.push(self.value.take().unwrap()).is_ok());
        self.slot.returned.notify_one();
    }
}

pub struct OwnerSlots<T> {
    slots: Box<[Slot<T>]>,
    recalling: AtomicBool,
}

impl<T> OwnerSlots<T> {
    pub fn new(width: usize, mut init: impl FnMut(usize) -> T) -> Self {
        let slots = (0..width)
            .map(|i| Slot {
                value: {
                    let slot = ConcurrentQueue::bounded(1);
                    assert!(slot.push(init(i)).is_ok());
                    slot
                },
                returned: Notify::new(),
            })
            .collect();
        Self {
            slots,
            recalling: AtomicBool::new(false),
        }
    }

    /// A collision only defers admission. No request is consumed on failure.
    pub fn visit<R>(&self, index: usize, run: impl FnOnce(&mut T) -> R) -> Option<R> {
        if self.recalling.load(Ordering::Acquire) {
            return None;
        }
        let slot = self.slots.get(index)?;
        let value = slot.value.pop().ok()?;
        let mut visit = Visit {
            slot,
            value: Some(value),
        };
        Some(run(visit.value.as_mut().unwrap()))
    }

    /// A single topology owner requests all slots in index order. Cancellation
    /// returns all acquired values and opens admission again. A stale wake
    /// merely retries the atomic claim, even after a cancelled recall.
    pub async fn recall(&self) -> Option<Recall<'_, T>> {
        if self.recalling.swap(true, Ordering::AcqRel) {
            return None;
        }
        let mut held = Recall {
            owners: self,
            visits: SmallVec::new(),
        };
        for slot in &self.slots {
            let value = loop {
                if let Ok(value) = slot.value.pop() {
                    break value;
                }
                slot.returned.notified().await;
            };
            held.visits.push(Visit {
                slot,
                value: Some(value),
            });
        }
        Some(held)
    }
}

pub struct Recall<'a, T> {
    owners: &'a OwnerSlots<T>,
    visits: SmallVec<[Visit<'a, T>; 8]>,
}
impl<T> Recall<'_, T> {
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.visits
            .iter_mut()
            .map(|slot| slot.value.as_mut().unwrap())
    }
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.visits.get_mut(index)?.value.as_mut()
    }
}
impl<T> Drop for Recall<'_, T> {
    fn drop(&mut self) {
        self.visits.clear();
        self.owners.recalling.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;
    #[test]
    fn recall_waits_for_visits_and_cancellation_restores_every_slot() {
        let owners = OwnerSlots::new(3, |i| i);
        assert!(owners.visit(3, |_| ()).is_none());
        owners
            .visit(1, |value| {
                assert!(owners.visit(1, |_| ()).is_none());
                owners.visit(2, |v| *v += 10).unwrap();
                let mut recall = Box::pin(owners.recall());
                use std::future::Future;
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(matches!(recall.as_mut().poll(&mut cx), Poll::Pending));
                assert!(owners.visit(0, |_| ()).is_none());
                assert!(owners.visit(2, |_| ()).is_none());
                drop(recall);
                assert_eq!(owners.visit(0, |v| *v), Some(0));
                *value += 1;
            })
            .unwrap();
        futures_lite::future::block_on(async {
            let mut all = owners.recall().await.unwrap();
            assert!(owners.recall().await.is_none());
            assert_eq!(all.iter_mut().map(|v| *v).collect::<Vec<_>>(), [0, 2, 12]);
            assert!(owners.visit(1, |_| ()).is_none());
            drop(all);
            assert_eq!(owners.visit(1, |v| *v), Some(2));
        })
    }
    #[test]
    fn racing_recall_keeps_exactly_one_owner_and_tracks_mutations() {
        let owners = OwnerSlots::new(2, |_| 0usize);
        std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for index in 0..2 {
                let set = &owners;
                workers.push(scope.spawn(move || {
                    for _ in 0..if cfg!(miri) { 4 } else { 1000 } {
                        while set.visit(index, |n| *n += 1).is_none() {
                            std::thread::yield_now();
                        }
                    }
                }));
            }
            for _ in 0..if cfg!(miri) { 4 } else { 100 } {
                let mut all = futures_lite::future::block_on(owners.recall()).unwrap();
                for n in all.iter_mut() {
                    *n += 1
                }
                drop(all);
                std::thread::yield_now();
            }
            for w in workers {
                w.join().unwrap()
            }
        });
        for i in 0..2 {
            assert_eq!(
                owners.visit(i, |n| *n),
                Some(if cfg!(miri) { 8 } else { 1100 })
            );
        }
    }
}
