mod admission;

#[path = "../src/tasks/local_pool/job.rs"]
mod job;
#[path = "../src/tasks/local_pool/worker.rs"]
mod worker;

fn main() -> std::io::Result<()> {
    admission::run()
}
