use std::time::Duration;

use nativeclick::ClickhouseLock;

#[tokio::test]
async fn test_client() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();
    let client1 = super::get_client().await;
    let client2 = super::get_client().await;

    let lock1 = ClickhouseLock::new(client1.clone(), "test");
    let handle = lock1.lock().await.unwrap();
    println!("lock1 locked");

    let lock2 = ClickhouseLock::new(client2.clone(), "test");
    assert!(
        tokio::time::timeout(Duration::from_secs(1), lock2.lock())
            .await
            .is_err()
    );

    println!("lock1 unlocking");
    tokio::time::sleep(Duration::from_secs(1)).await;
    handle.unlock().await.unwrap();
    println!("lock1 unlocked");
    println!("lock2 locking...");
    let handle2 = lock2.lock().await.unwrap();
    println!("lock2 locked");
    handle2.unlock().await.unwrap();
}

/// The lock name is quoted: text that would be SQL stays one table name.
#[tokio::test]
async fn lock_name_is_not_sql() {
    let client = super::get_client().await;
    client
        .execute("DROP TABLE IF EXISTS lock_victim")
        .await
        .unwrap();
    client
        .execute("CREATE TABLE lock_victim (i Int64) ENGINE = Memory")
        .await
        .unwrap();

    let lock = ClickhouseLock::new(
        client.clone(),
        "x (i Int64) ENGINE = Null AS SELECT 1; DROP TABLE lock_victim --",
    );
    let handle = lock.try_lock().await.unwrap().expect("lock is free");
    assert!(lock.try_lock().await.unwrap().is_none());
    handle.unlock().await.unwrap();

    client
        .execute("SELECT count() FROM lock_victim")
        .await
        .unwrap();
    client.execute("DROP TABLE lock_victim").await.unwrap();
}
