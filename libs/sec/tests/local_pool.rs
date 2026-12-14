use futures_lite::future::block_on;
use sec::{Error, local_pool::LocalPoolBuilder};
use std::{cell::Cell, rc::Rc, thread};

#[test]
fn default_pool_runs_jobs_on_one_worker() -> sec::Result<()> {
    let pool = LocalPoolBuilder::new().build_typed_with(|| {
        let count = Rc::new(Cell::new(0));
        Ok(async move |()| {
            let owner = thread::current().id();
            tokio::task::yield_now().await;
            assert_eq!(owner, thread::current().id());
            count.set(count.get() + 1);
            (owner, count.get())
        })
    })?;
    block_on(async {
        let handle = pool.handle();
        let first = handle.dispatch(()).await?;
        let second = handle.dispatch(()).await?;
        let mut results = [
            first.await.expect("first job replied"),
            second.await.expect("second job replied"),
        ];
        results.sort_by_key(|&(_, count)| count);
        assert_eq!(results[0].0, results[1].0);
        assert_eq!([results[0].1, results[1].1], [1, 2]);
        pool.shutdown().await;
        assert!(matches!(handle.dispatch(()).await, Err(Error::PoolClosed)));
        Ok(())
    })
}
