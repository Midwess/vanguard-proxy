use futures_channel::oneshot;
use pin_project_lite::pin_project;
use reusable_box_future::ReusableLocalBoxFuture;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
};

pub(super) type LocalJob = ReusableLocalBoxFuture<()>;

pub(super) fn start_job<T: 'static>(
    slot: Option<LocalJob>,
    reply: oneshot::Sender<T>,
    work: impl Future<Output = T> + 'static,
) -> LocalJob {
    let future = JobFuture {
        reply: Some(reply),
        work: Some(work),
    };
    match slot {
        Some(mut slot) => {
            slot.set(future);
            slot
        }
        None => LocalJob::new(future),
    }
}

pin_project! {
    struct JobFuture<F, T> {
        reply: Option<oneshot::Sender<T>>,
        #[pin]
        work: Option<F>,
    }
}

impl<F: Future<Output = T>, T> Future for JobFuture<F, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut job = self.project();
        let Some(reply) = job.reply.as_mut() else {
            return Poll::Ready(());
        };
        let result = if reply.poll_canceled(cx).is_ready() {
            None
        } else {
            let work = job.work.as_mut().as_pin_mut().expect("pending job");
            match catch_unwind(AssertUnwindSafe(|| work.poll(cx))) {
                Ok(Poll::Pending) => return Poll::Pending,
                Ok(Poll::Ready(output)) => Some(output),
                Err(_) => None,
            }
        };
        job.work.set(None);
        let reply = job.reply.take().expect("pending job reply");
        if let Some(output) = result {
            let _ = reply.send(output);
        }
        Poll::Ready(())
    }
}
