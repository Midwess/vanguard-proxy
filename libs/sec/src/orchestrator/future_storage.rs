use super::schedule::{EventBlocks, poll_stream_item};
use crate::Result;
use bumpalo::{Bump, boxed::Box as ArenaBox};
use futures_lite::Stream;
use pin_project_lite::pin_project;
use smallvec::SmallVec;
use std::{
    alloc::{self, Layout},
    cell::{Cell, RefCell},
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    ptr::{self, NonNull},
    slice,
    task::{Context, Poll},
};

#[derive(Default)]
pub(super) struct FutureStorage {
    /// Holds handlers of the emitting executor, and steps that outgrow `step`.
    arena: Bump,
    available: RefCell<SmallVec<[Slot; 2]>>,
    recycle_slots: bool,
    /// Holds the handlers of non-emitting steps until the entity first emits.
    step: StepArena,
    /// Set once the entity has run an emitting dispatch. Its later steps then share
    /// the arena instead of keeping a second block alive beside it.
    arena_only: bool,
}

/// One exactly sized block that every non-emitting step bump-allocates from.
///
/// The bump arena's first chunk is at least 512 bytes and later chunks double,
/// while most steps need far less. The block instead grows to the largest step an
/// entity has run, so a connection whose steps hold one small handler keeps a block
/// of that handler's size. A step that outgrows the block borrows from the bump
/// arena once; the next reset grows the block to that step's total and frees the arena.
#[derive(Default)]
struct StepArena {
    block: Cell<Option<NonNull<u8>>>,
    capacity: Cell<usize>,
    /// Bytes the current step has requested, including any that overflowed.
    used: Cell<usize>,
}

/// Larger alignments overflow to the bump arena.
const STEP_ALIGN: usize = 16;

impl StepArena {
    fn alloc(&self, layout: Layout) -> Option<NonNull<u8>> {
        if layout.size() == 0 || layout.align() > STEP_ALIGN {
            return None;
        }
        // Nothing lives in the block before the first allocation of a step, so a
        // single-handler step can size it exactly on the spot.
        if self.used.get() == 0 && layout.size() > self.capacity.get() {
            self.resize(layout.size());
        }
        let start = self.used.get().next_multiple_of(layout.align());
        let end = start.checked_add(layout.size())?;
        self.used.set(end);
        if end > self.capacity.get() {
            return None;
        }
        let block = self.block.get()?;
        // SAFETY: start..end lies within the block, which is STEP_ALIGN-aligned, and
        // start is a multiple of layout.align(), which divides STEP_ALIGN.
        Some(unsafe { block.add(start) })
    }

    /// Starts a new step, growing the block to what the previous step requested.
    /// Returns whether that step overflowed into the bump arena.
    fn reset(&mut self) -> bool {
        let requested = self.used.replace(0);
        let overflowed = requested > *self.capacity.get_mut();
        if overflowed {
            self.resize(requested);
        }
        overflowed
    }

    /// Replaces the block. Callers guarantee no allocation from it is still live.
    fn resize(&self, size: usize) {
        self.release();
        let Ok(layout) = Layout::from_size_align(size.next_multiple_of(STEP_ALIGN), STEP_ALIGN)
        else {
            return;
        };
        // SAFETY: The layout has a nonzero size because callers request at least one byte.
        let block = NonNull::new(unsafe { alloc::alloc(layout) })
            .unwrap_or_else(|| alloc::handle_alloc_error(layout));
        self.block.set(Some(block));
        self.capacity.set(layout.size());
    }

    fn release(&self) {
        if let Some(block) = self.block.take() {
            let capacity = self.capacity.replace(0);
            // SAFETY: The block was allocated with this capacity and STEP_ALIGN, and
            // callers guarantee nothing allocated from it is still live.
            unsafe {
                alloc::dealloc(
                    block.as_ptr(),
                    Layout::from_size_align_unchecked(capacity, STEP_ALIGN),
                )
            };
        }
    }
}

impl Drop for StepArena {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Copy)]
struct Slot {
    pointer: NonNull<u8>,
    layout: Layout,
}

pub(super) struct StoredFuture<'a> {
    future: Option<Pin<ArenaBox<'a, dyn HandlerTask + 'a>>>,
    storage: Option<&'a FutureStorage>,
}

impl FutureStorage {
    pub(super) fn prepare(&mut self, recycle_slots: bool) {
        if self.recycle_slots != recycle_slots {
            self.reset();
            self.recycle_slots = recycle_slots;
            if recycle_slots && !self.arena_only {
                self.arena_only = true;
                self.step.release();
            }
        }
    }

    pub(super) fn reset(&mut self) {
        self.available.get_mut().clear();
        if !self.arena_only && self.step.reset() && !self.recycle_slots {
            // The block now fits the step that overflowed, so drop the arena's chunks.
            self.arena = Bump::new();
        } else {
            self.arena.reset();
        }
    }

    /// Memory for a non-emitting step: the step block while the entity has one,
    /// otherwise the arena.
    fn step_alloc(&self, layout: Layout) -> NonNull<u8> {
        if !self.arena_only
            && let Some(pointer) = self.step.alloc(layout)
        {
            return pointer;
        }
        self.arena.alloc_layout(layout)
    }

    /// Allocates empty handler slots that live until the next reset.
    ///
    /// Only the non-emitting executor uses this, because it resets before every
    /// step. Dropping the returned slots drops any handler futures still in them.
    pub(super) fn slots<'a>(&'a self, len: usize) -> Slots<'a> {
        debug_assert!(
            !self.recycle_slots,
            "the emitting executor never resets, so slots would accumulate"
        );
        let layout =
            Layout::array::<Option<StoredFuture<'a>>>(len).expect("slot count fits in memory");
        let slots = self.step_alloc(layout).cast::<Option<StoredFuture<'a>>>();
        for index in 0..len {
            // SAFETY: The allocation holds len elements of this type and is aligned for it.
            unsafe { slots.add(index).write(None) };
        }
        // SAFETY: Every element is initialized, and the memory stays allocated until
        // the next reset, which needs exclusive access to this storage.
        Slots(unsafe { slice::from_raw_parts_mut(slots.as_ptr(), len) })
    }

    pub(super) fn store<'a, F: Future<Output = HandlerResult> + 'a>(
        &'a self,
        work: F,
    ) -> StoredFuture<'a> {
        self.store_task(FutureTask { work })
    }

    pub(super) fn store_stream<'a, F: Future<Output = HandlerResult> + 'a>(
        &'a self,
        work: F,
    ) -> StoredFuture<'a> {
        self.store_task(StreamTask { work: Some(work) })
    }

    fn store_task<'a, F: HandlerTask + 'a>(&'a self, work: F) -> StoredFuture<'a> {
        let pointer = self.allocate(Layout::new::<F>()).cast::<F>().as_ptr();
        // SAFETY: The slot is vacant and has F's exact layout, alignment, and provenance.
        unsafe { pointer.write(work) };
        let pointer: *mut dyn HandlerTask = pointer;
        // SAFETY: The storage keeps this memory until a reset, which needs exclusive
        // access, and the pinned box owns the initialized future. The box drops the
        // future in place without freeing memory. StoredFuture drops that box before
        // putting a recycled slot back in circulation.
        let future = Pin::from(unsafe { ArenaBox::from_raw(pointer) });
        StoredFuture {
            future: Some(future),
            storage: self.recycle_slots.then_some(self),
        }
    }
}

impl FutureStorage {
    /// Finds memory for one handler: a recycled slot of the same layout in emitting
    /// mode, otherwise the step block. Keeping this out of the generic `store_task`
    /// leaves one copy of it instead of one per handler type.
    fn allocate(&self, layout: Layout) -> NonNull<u8> {
        if self.recycle_slots {
            let mut available = self.available.borrow_mut();
            if let Some(index) = available.iter().rposition(|slot| slot.layout == layout) {
                return available.swap_remove(index).pointer;
            }
            return self.arena.alloc_layout(layout);
        }
        self.step_alloc(layout)
    }
}

/// Handler futures for one parallel group, stored in the arena.
pub(super) struct Slots<'a>(&'a mut [Option<StoredFuture<'a>>]);

impl<'a> Deref for Slots<'a> {
    type Target = [Option<StoredFuture<'a>>];

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl DerefMut for Slots<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0
    }
}

impl Drop for Slots<'_> {
    fn drop(&mut self) {
        // The arena does not run destructors, so release each handler's borrows here.
        self.0.fill_with(|| None);
    }
}

impl StoredFuture<'_> {
    pub(super) fn poll_handler(&mut self, cx: &mut Context<'_>) -> Poll<HandlerUpdate> {
        self.future
            .as_mut()
            .expect("stored handler")
            .as_mut()
            .poll_handler(cx)
    }
}

impl Future for StoredFuture<'_> {
    type Output = HandlerResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.future
            .as_mut()
            .expect("stored handler")
            .as_mut()
            .poll_future(cx)
    }
}

pub(super) type HandlerResult = Result<Option<EventBlocks>>;

pub(super) enum HandlerUpdate {
    Yielded(EventBlocks),
    Complete {
        result: HandlerResult,
        yielded: Option<EventBlocks>,
    },
}

trait HandlerTask {
    fn poll_future(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<HandlerResult> {
        unreachable!("stream handlers use the event executor")
    }

    fn poll_handler(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<HandlerUpdate>;
}

pin_project! {
    struct FutureTask<F> {
        #[pin]
        work: F,
    }
}

impl<F: Future<Output = HandlerResult>> HandlerTask for FutureTask<F> {
    fn poll_future(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<HandlerResult> {
        self.project().work.poll(cx)
    }

    fn poll_handler(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<HandlerUpdate> {
        self.poll_future(cx).map(|result| HandlerUpdate::Complete {
            result,
            yielded: None,
        })
    }
}

pin_project! {
    struct StreamTask<F> {
        #[pin]
        work: Option<F>,
    }
}

impl<F: Future<Output = HandlerResult>> Stream for StreamTask<F> {
    type Item = HandlerUpdate;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<HandlerUpdate>> {
        let stream = std::ptr::from_ref(self.as_ref().get_ref()).cast();
        let mut task = self.project();
        let Some(work) = task.work.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        let (result, yielded) = poll_stream_item(stream, || work.poll(cx));
        match (result, yielded) {
            (Poll::Ready(result), yielded) => {
                task.work.set(None);
                Poll::Ready(Some(HandlerUpdate::Complete { result, yielded }))
            }
            (Poll::Pending, Some(item)) => Poll::Ready(Some(HandlerUpdate::Yielded(item))),
            (Poll::Pending, None) => Poll::Pending,
        }
    }
}

impl<F: Future<Output = HandlerResult>> HandlerTask for StreamTask<F> {
    fn poll_handler(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<HandlerUpdate> {
        self.poll_next(cx)
            .map(|item| item.expect("completed stream is no longer scheduled"))
    }
}

impl Drop for StoredFuture<'_> {
    fn drop(&mut self) {
        let future = self.future.take().expect("stored future");
        if let Some(storage) = self.storage {
            let layout = Layout::for_value(future.as_ref().get_ref());
            // SAFETY: Only the owning pointer is moved. The future is dropped
            // in place before the allocation is made available for reuse.
            let pointer = ArenaBox::into_raw(unsafe { Pin::into_inner_unchecked(future) });
            // SAFETY: This pointer still owns the initialized future and its drop glue.
            unsafe { ptr::drop_in_place(pointer) };
            storage.available.borrow_mut().push(Slot {
                pointer: NonNull::new(pointer.cast()).expect("arena allocation"),
                layout,
            });
        }
    }
}
