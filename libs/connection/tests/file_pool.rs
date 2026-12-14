#![cfg(all(unix, feature = "file-pool"))]

use std::io;
use vanguard_connection::file_temp::Pool;

#[tokio::test]
async fn a_new_lease_cannot_read_a_previous_leases_bytes() -> io::Result<()> {
    let pool = Pool::default();
    let mut file = pool.retrieve().await?;
    let (result, _) = file.write_all(b"previous contents".to_vec()).await;
    result?;
    drop(file);

    let mut file = pool.retrieve().await?;
    assert_eq!(file.logical_len(), 0);
    let (result, buffer) = file.read_at(Vec::with_capacity(32), 0).await;
    assert_eq!(result?, 0);
    assert!(buffer.is_empty());

    let (result, _) = file.write_all(b"new".to_vec()).await;
    result?;
    let (result, buffer) = file.read_at(Vec::with_capacity(32), 1).await;
    assert_eq!(result?, 2);
    assert_eq!(buffer, b"ew");
    Ok(())
}
