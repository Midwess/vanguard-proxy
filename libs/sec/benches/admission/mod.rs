use super::{
    job::{LocalJob, start_job},
    worker::Worker,
};
use async_channel::{Sender, TrySendError};
use futures_channel::oneshot;
use futures_lite::future::block_on;
use std::{
    collections::VecDeque,
    io::{self, Write},
    os::unix::net,
    sync::{Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};
use tokio::{io::AsyncReadExt, net::UnixStream, runtime};

const WINDOW: usize = 32;
const CAPACITY_PER_WORKER: usize = 64;
const JOBS_PER_PRODUCER: usize = 12_000;
const REPEATS: usize = 5;

type Reply = oneshot::Sender<io::Result<Sample>>;
type BoxedJob = Box<dyn FnOnce(usize, Option<LocalJob>) -> LocalJob + Send>;

struct ConnectionJob {
    socket: Option<net::UnixStream>,
    submitted: Instant,
    reply: Reply,
}

impl ConnectionJob {
    fn start(self, worker: usize, slot: Option<LocalJob>) -> LocalJob {
        start_job(slot, self.reply, async move {
            let admission = self.submitted.elapsed();
            if let Some(socket) = self.socket {
                let byte = UnixStream::from_std(socket)?.read_u8().await?;
                if byte != 42 {
                    return Err(io::Error::other("unexpected socket payload"));
                }
            }
            Ok(Sample { admission, worker })
        })
    }
}

struct Sample {
    admission: Duration,
    worker: usize,
}

#[derive(Clone, Copy)]
enum Variant {
    BoxedShared,
    TypedShared,
    TypedSharded,
}

impl Variant {
    fn name(self) -> &'static str {
        match self {
            Self::BoxedShared => "boxed/shared",
            Self::TypedShared => "typed/shared",
            Self::TypedSharded => "typed/per-worker",
        }
    }

    fn measure(self, workers: usize, producers: usize, socket_io: bool) -> io::Result<Measurement> {
        match self {
            Self::BoxedShared => measure(
                workers,
                producers,
                socket_io,
                false,
                |job| -> BoxedJob { Box::new(move |worker, slot| job.start(worker, slot)) },
                |job, worker, slot| job(worker, slot),
            ),
            Self::TypedShared | Self::TypedSharded => measure(
                workers,
                producers,
                socket_io,
                matches!(self, Self::TypedSharded),
                |job| job,
                ConnectionJob::start,
            ),
        }
    }
}

struct Measurement {
    rate: f64,
    p99: Duration,
}

pub(super) fn run() -> io::Result<()> {
    println!("Median of {REPEATS} runs, {JOBS_PER_PRODUCER} jobs per producer, window {WINDOW}");
    println!("Workload, workers, producers, dispatch, jobs/s, jobs/s range, admission p99 (us)");
    for socket_io in [false, true] {
        for (workers, producers) in [(1, 1), (4, 4)] {
            let variants = [
                Variant::BoxedShared,
                Variant::TypedShared,
                Variant::TypedSharded,
            ];
            let count = if workers == 1 { 2 } else { variants.len() };
            let mut measurements = [Vec::new(), Vec::new(), Vec::new()];
            for repeat in 0..REPEATS {
                for step in 0..count {
                    let index = (step + repeat) % count;
                    measurements[index]
                        .push(variants[index].measure(workers, producers, socket_io)?);
                }
            }
            for (variant, mut runs) in variants.into_iter().zip(measurements).take(count) {
                runs.sort_unstable_by(|a, b| a.rate.total_cmp(&b.rate));
                let rate = runs[REPEATS / 2].rate;
                let low = runs[0].rate;
                let high = runs[REPEATS - 1].rate;
                runs.sort_unstable_by_key(|run| run.p99);
                let p99 = runs[REPEATS / 2].p99.as_secs_f64() * 1_000_000.0;
                let workload = if socket_io {
                    "socket pair + read"
                } else {
                    "admission only"
                };
                println!(
                    "{workload}, {workers}, {producers}, {}, {rate:.0}, {low:.0}–{high:.0}, {p99:.1}",
                    variant.name()
                );
            }
        }
    }
    Ok(())
}

fn measure<J: Send + 'static>(
    workers: usize,
    producers: usize,
    socket_io: bool,
    sharded: bool,
    encode: impl Fn(ConnectionJob) -> J + Sync,
    start: impl Fn(J, usize, Option<LocalJob>) -> LocalJob + Copy + Send + 'static,
) -> io::Result<Measurement> {
    let queues = if sharded { workers } else { 1 };
    let capacity = CAPACITY_PER_WORKER * workers / queues;
    let channels: Vec<_> = (0..queues)
        .map(|_| async_channel::bounded(capacity))
        .collect();
    let senders: Vec<_> = channels.iter().map(|(sender, _)| sender.clone()).collect();
    let workers_ready: Vec<_> = (0..workers)
        .map(|index| {
            let (sender, receiver) = &channels[index % queues];
            let (sender, receiver) = (sender.clone(), receiver.clone());
            let (ready, started) = mpsc::sync_channel(1);
            let worker = thread::spawn(move || {
                let setup = runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .and_then(|rt| Ok((rt, Worker::new(64)?)));
                match setup {
                    Ok((runtime, worker)) => {
                        if ready.send(Ok(())).is_ok() {
                            runtime.block_on(
                                worker.run(receiver, &sender, |job, slot| start(job, index, slot)),
                            );
                        }
                    }
                    Err(err) => {
                        let _ = ready.send(Err(err));
                    }
                }
            });
            (worker, started)
        })
        .collect();

    let result = (|| {
        for (_, started) in &workers_ready {
            started.recv().map_err(io::Error::other)??;
        }
        let barrier = Barrier::new(producers + 1);
        thread::scope(|scope| {
            let tasks: Vec<_> = (0..producers)
                .map(|index| {
                    let (barrier, senders, encode) = (&barrier, &senders, &encode);
                    scope.spawn(move || {
                        let mut samples = Vec::with_capacity(JOBS_PER_PRODUCER);
                        let mut pending = VecDeque::with_capacity(WINDOW);
                        barrier.wait();
                        block_on(async {
                            for sequence in 0..JOBS_PER_PRODUCER {
                                let socket = if socket_io {
                                    let (reader, mut writer) = net::UnixStream::pair()?;
                                    reader.set_nonblocking(true)?;
                                    writer.write_all(&[42])?;
                                    Some(reader)
                                } else {
                                    None
                                };
                                let submitted = Instant::now();
                                let (reply, result) = oneshot::channel();
                                let job = encode(ConnectionJob {
                                    socket,
                                    submitted,
                                    reply,
                                });
                                submit(senders, index + sequence, job).await?;
                                pending.push_back(result);
                                if pending.len() == WINDOW {
                                    samples.push(
                                        pending
                                            .pop_front()
                                            .unwrap()
                                            .await
                                            .map_err(io::Error::other)??,
                                    );
                                }
                            }
                            for result in pending {
                                samples.push(result.await.map_err(io::Error::other)??);
                            }
                            Ok::<_, io::Error>(samples)
                        })
                    })
                })
                .collect();
            let start = Instant::now();
            barrier.wait();
            let mut samples = Vec::with_capacity(JOBS_PER_PRODUCER * producers);
            for task in tasks {
                samples.extend(task.join().expect("benchmark producer panicked")?);
            }
            let rate = samples.len() as f64 / start.elapsed().as_secs_f64();
            assert!(samples.iter().all(|sample| sample.worker < workers));
            let p99 = (samples.len() * 99).div_ceil(100) - 1;
            let (_, sample, _) = samples.select_nth_unstable_by_key(p99, |sample| sample.admission);
            Ok(Measurement {
                rate,
                p99: sample.admission,
            })
        })
    })();
    for sender in &senders {
        sender.close();
    }
    for (worker, _) in workers_ready {
        worker.join().expect("benchmark worker panicked");
    }
    result
}

async fn submit<J>(queues: &[Sender<J>], index: usize, mut job: J) -> io::Result<()> {
    let first = index % queues.len();
    if queues.len() > 1 {
        for offset in 0..queues.len() {
            match queues[(first + offset) % queues.len()].try_send(job) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(pending)) => job = pending,
                Err(TrySendError::Closed(_)) => return Err(io::ErrorKind::BrokenPipe.into()),
            }
        }
    }
    queues[first]
        .send(job)
        .await
        .map_err(|_| io::ErrorKind::BrokenPipe.into())
}
