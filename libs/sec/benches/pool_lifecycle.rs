use futures_lite::future::block_on;
use sec::tasks::local_pool::LocalPoolBuilder;
use std::time::{Duration, Instant};

const SAMPLES: usize = 9;

fn main() -> sec::Result<()> {
    println!("Median of {SAMPLES} runs");
    println!("workers, start (ms), stop (ms), async shutdown (ms)");
    for workers in [1, 4, 12] {
        let mut start = Vec::with_capacity(SAMPLES);
        let mut stop = Vec::with_capacity(SAMPLES);
        let mut shutdown = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let began = Instant::now();
            let pool = LocalPoolBuilder::new().num_threads(workers).build()?;
            start.push(began.elapsed());
            let began = Instant::now();
            drop(pool);
            stop.push(began.elapsed());

            let pool = LocalPoolBuilder::new().num_threads(workers).build()?;
            let began = Instant::now();
            block_on(pool.shutdown());
            shutdown.push(began.elapsed());
        }
        println!(
            "{workers}, {:.2}, {:.2}, {:.2}",
            median_ms(&mut start),
            median_ms(&mut stop),
            median_ms(&mut shutdown)
        );
    }
    Ok(())
}

fn median_ms(samples: &mut [Duration]) -> f64 {
    samples.sort_unstable();
    samples[samples.len() / 2].as_secs_f64() * 1e3
}
