#![cfg(target_os = "macos")]
use bytes::Bytes;
use monsterft::net::iceoryx::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace};
use std::{
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

struct ChildGuard(Option<std::process::Child>);
impl ChildGuard {
    fn take(&mut self) -> std::process::Child {
        self.0.take().unwrap()
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TestNamespace {
    _directory: tempfile::TempDir,
    namespace: IpcNamespace,
}
impl TestNamespace {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = tempfile::tempdir_in("/tmp").unwrap();
        let namespace = IpcNamespace {
            directory: directory.path().to_owned(),
            prefix: format!(
                "mft{}n{}x",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ),
        };
        Self {
            _directory: directory,
            namespace,
        }
    }
    fn options(&self) -> IpcOptions {
        IpcOptions {
            namespace: Some(self.namespace.clone()),
            ..IpcOptions::default()
        }
    }
    fn cleanup(&self) {
        cleanup_namespace(&self.namespace).unwrap();
    }
}

fn names() -> (String, String) {
    // Concurrent calls can observe the same clock value, even with as_nanos().
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = format!(
        "mft-test-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    (format!("{id}/a"), format!("{id}/b"))
}
fn run(future: impl std::future::Future<Output = ()>) {
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future);
}

#[test]
fn bytes_roundtrip_and_notifications() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut a = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut b = IpcEndpoint::open(&bn, &an, ns.options()).unwrap();
        tokio::try_join!(a.ready(), b.ready()).unwrap();
        let a_send = a.sender();
        let b_send = b.sender();
        let sizes = [0, 17, 4096, 1024 * 1024, 13, 8 * 1024 * 1024, 1];
        let echo = async {
            for _ in sizes {
                let bytes = b.recv().await.unwrap();
                b_send.send(bytes).unwrap();
            }
            // Drive the last queued response before waiting for one final message.
            assert_eq!(b.recv().await.unwrap(), Bytes::from_static(b"done"));
        };
        let client = async {
            for len in sizes {
                let bytes = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
                a_send.send(bytes.clone()).unwrap();
                let got = a.recv().await.unwrap();
                assert_eq!(got, bytes);
                assert_eq!(a_send.queued_bytes(), 0);
            }
            a_send.send(Bytes::from_static(b"done")).unwrap();
            // The echo completes after publication while this future waits for a response.
            let _ = a.recv().await;
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! { _ = echo => {}, _ = client => panic!("client should await termination") }
        }).await.unwrap();
        drop(a);
        drop(b);
        ns.cleanup();
    });
}

#[test]
fn overflow_and_stop_are_terminal() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let options = IpcOptions {
            namespace: Some(ns.namespace.clone()),
            max_frame_bytes: 16,
            max_queued_bytes: 32,
            max_queued_messages: 2,
        };
        let a = IpcEndpoint::open(&an, &bn, options).unwrap();
        let sender = a.sender();
        sender.send(Bytes::from(vec![1; 16])).unwrap();
        sender.send(Bytes::from(vec![2; 16])).unwrap();
        assert!(sender.send(Bytes::new()).is_err());
        assert!(sender.is_stopped());
        assert_eq!(sender.queued_bytes(), 0);
        assert!(sender.send(Bytes::new()).is_err());
        drop(a);
        ns.cleanup();
    });
}

#[test]
fn missing_subscriber_does_not_accept_delivery() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut a = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut b = IpcEndpoint::open(&bn, &an, ns.options()).unwrap();
        tokio::try_join!(a.ready(), b.ready()).unwrap();
        drop(b);
        a.sender().send(Bytes::from_static(b"must fail")).unwrap();
        assert!(a.recv().await.is_err());
        assert!(a.sender().is_stopped());
        drop(a);
        ns.cleanup();
    });
}

#[test]
fn child_process_echo() {
    let Ok(an) = std::env::var("MFT_IPC_CHILD_A") else {
        return;
    };
    let bn = std::env::var("MFT_IPC_CHILD_B").unwrap();
    let directory = std::env::var("MFT_IPC_CHILD_DIR").unwrap();
    let prefix = std::env::var("MFT_IPC_CHILD_PREFIX").unwrap();
    run(async {
        let options = IpcOptions {
            namespace: Some(IpcNamespace {
                directory: directory.into(),
                prefix,
            }),
            ..IpcOptions::default()
        };
        let mut endpoint = IpcEndpoint::open(&bn, &an, options).unwrap();
        endpoint.ready().await.unwrap();
        let bytes = endpoint.recv().await.unwrap();
        endpoint.sender().send(bytes).unwrap();
        assert_eq!(endpoint.recv().await.unwrap(), Bytes::from_static(b"exit"));
    });
}

#[test]
fn real_child_process_roundtrip() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut endpoint = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut child = ChildGuard(Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child_process_echo", "--nocapture"])
                .env("MFT_IPC_CHILD_A", &an)
                .env("MFT_IPC_CHILD_B", &bn)
                .env("MFT_IPC_CHILD_DIR", &ns.namespace.directory)
                .env("MFT_IPC_CHILD_PREFIX", &ns.namespace.prefix)
                .spawn()
                .unwrap(),
        ));
        tokio::time::timeout(Duration::from_secs(5), endpoint.ready())
            .await
            .unwrap()
            .unwrap();
        let payload = Bytes::from(vec![73; 2 * 1024 * 1024]);
        endpoint.sender().send(payload.clone()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), endpoint.recv())
                .await
                .unwrap()
                .unwrap(),
            payload
        );
        endpoint.sender().send(Bytes::from_static(b"exit")).unwrap();
        // Publish then allow the child to exit, without requiring a response.
        let _ = tokio::time::timeout(Duration::from_secs(2), endpoint.recv()).await;
        assert!(child.take().wait().unwrap().success());
        drop(endpoint);
        ns.cleanup();
    });
}

#[test]
fn shared_memory_queue_does_not_overwrite() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut a = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut b = IpcEndpoint::open(&bn, &an, ns.options()).unwrap();
        tokio::try_join!(a.ready(), b.ready()).unwrap();
        for n in 1u8..=40 {
            a.sender().send(Bytes::from(vec![n; 16])).unwrap();
        }
        let pump_a = async {
            let _ = a.recv().await;
        };
        let drain_b = async {
            for n in 1u8..=40 {
                assert_eq!(b.recv().await.unwrap(), Bytes::from(vec![n; 16]));
            }
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = drain_b => {},
                _ = pump_a => panic!("sender should not fail while backpressured"),
            }
        })
        .await
        .unwrap();
        drop(a);
        drop(b);
        ns.cleanup();
    });
}

#[test]
fn idle_recv_observes_peer_drop_after_draining_buffered_frames() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut a = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut b = IpcEndpoint::open(&bn, &an, ns.options()).unwrap();
        tokio::try_join!(a.ready(), b.ready()).unwrap();

        // Dropping peer while receiver is idle wakes recv() with BrokenPipe.
        let drop_peer = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            drop(b);
        };
        let (result, ()) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(1), a.recv()),
            drop_peer
        );
        assert_eq!(
            result.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );
        assert!(a.sender().is_stopped());
        assert!(a.ready().await.is_err());
        drop(a);
        ns.cleanup();
    });
}

#[test]
fn namespace_child() {
    let Ok(directory) = std::env::var("MFT_NAMESPACE_DIR") else {
        return;
    };
    let prefix = std::env::var("MFT_NAMESPACE_PREFIX").unwrap();
    let an = std::env::var("MFT_NAMESPACE_A").unwrap();
    let bn = std::env::var("MFT_NAMESPACE_B").unwrap();
    run(async {
        let options = IpcOptions {
            namespace: Some(IpcNamespace {
                directory: directory.into(),
                prefix,
            }),
            ..IpcOptions::default()
        };
        let mut endpoint = IpcEndpoint::open(&bn, &an, options).unwrap();
        endpoint.ready().await.unwrap();
        let _ = endpoint.recv().await;
    });
}

fn shm_state_count(prefix: &str) -> usize {
    std::fs::read_dir("/tmp")
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(prefix) && name.ends_with(".shm_state"))
        })
        .count()
}

#[test]
fn only_owned_namespace_is_cleaned_after_child_exit() {
    run(async {
        let ns = TestNamespace::new();
        let (an, bn) = names();
        let mut endpoint = IpcEndpoint::open(&an, &bn, ns.options()).unwrap();
        let mut child = ChildGuard(Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "namespace_child", "--nocapture"])
                .env("MFT_NAMESPACE_DIR", &ns.namespace.directory)
                .env("MFT_NAMESPACE_PREFIX", &ns.namespace.prefix)
                .env("MFT_NAMESPACE_A", &an)
                .env("MFT_NAMESPACE_B", &bn)
                .spawn()
                .unwrap(),
        ));
        tokio::time::timeout(Duration::from_secs(5), endpoint.ready())
            .await
            .unwrap()
            .unwrap();
        assert!(shm_state_count(&ns.namespace.prefix) > 0);
        assert!(cleanup_namespace(&ns.namespace).is_err());
        let mut child = child.take();
        child.kill().unwrap();
        child.wait().unwrap();
        drop(endpoint);
        ns.cleanup();
        assert_eq!(shm_state_count(&ns.namespace.prefix), 0);
        ns.cleanup();
    });
}

#[test]
fn cleanup_namespace_sweeps_orphan_shm_state_without_touching_live_namespace() {
    run(async {
        let dead_ns = TestNamespace::new();
        let live_ns = TestNamespace::new();
        let (an, bn) = names();
        let live_endpoint = IpcEndpoint::open(&an, &bn, live_ns.options()).unwrap();
        let live_before = shm_state_count(&live_ns.namespace.prefix);
        assert!(live_before > 0);

        let real_name = format!("mft_orph_{}\0", std::process::id());
        let fd = unsafe {
            libc::shm_open(
                real_name.as_ptr().cast(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600,
            )
        };
        assert!(
            fd >= 0,
            "shm_open failed: {}",
            std::io::Error::last_os_error()
        );
        unsafe { libc::close(fd) };

        let mut payload = [0u8; 37];
        payload[..real_name.len()].copy_from_slice(real_name.as_bytes());
        let state_path = format!("/tmp/{}orphan.shm_state", dead_ns.namespace.prefix);
        std::fs::write(&state_path, payload).unwrap();
        assert_eq!(shm_state_count(&dead_ns.namespace.prefix), 1);

        dead_ns.cleanup();
        assert_eq!(shm_state_count(&dead_ns.namespace.prefix), 0);
        assert!(!std::path::Path::new(&state_path).exists());

        let reopen = unsafe { libc::shm_open(real_name.as_ptr().cast(), libc::O_RDONLY, 0) };
        assert_eq!(reopen, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ENOENT)
        );

        let err = cleanup_namespace(&live_ns.namespace).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(shm_state_count(&live_ns.namespace.prefix), live_before);

        drop(live_endpoint);
        live_ns.cleanup();
        assert_eq!(shm_state_count(&live_ns.namespace.prefix), 0);
    });
}

#[test]
fn oversized_namespace_path_is_rejected_before_socket_creation() {
    run(async {
        let (an, bn) = names();
        let options = IpcOptions {
            namespace: Some(IpcNamespace {
                directory: format!("/tmp/{}", "a".repeat(50)).into(),
                prefix: "mft_too_long_".into(),
            }),
            ..IpcOptions::default()
        };
        let err = IpcEndpoint::open(&an, &bn, options).err().unwrap();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    });
}

fn walk_matching_files(
    dir: &std::path::Path,
    suffix: &str,
    mut f: impl FnMut(&std::path::Path),
) -> usize {
    let mut matched = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.ends_with(suffix))
            {
                f(&path);
                matched += 1;
            }
        }
    }
    matched
}

#[test]
fn cleanup_namespace_recovers_dead_node_missing_details() {
    run(async {
        let live_ns = TestNamespace::new();
        let (live_a, live_b) = names();
        let live_endpoint = IpcEndpoint::open(&live_a, &live_b, live_ns.options()).unwrap();
        let live_before = shm_state_count(&live_ns.namespace.prefix);
        assert!(live_before > 0);

        let dead_ns = TestNamespace::new();
        let (an, bn) = names();
        let mut endpoint = IpcEndpoint::open(&an, &bn, dead_ns.options()).unwrap();
        let mut child = ChildGuard(Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "namespace_child", "--nocapture"])
                .env("MFT_NAMESPACE_DIR", &dead_ns.namespace.directory)
                .env("MFT_NAMESPACE_PREFIX", &dead_ns.namespace.prefix)
                .env("MFT_NAMESPACE_A", &an)
                .env("MFT_NAMESPACE_B", &bn)
                .spawn()
                .unwrap(),
        ));
        tokio::time::timeout(Duration::from_secs(5), endpoint.ready())
            .await
            .unwrap()
            .unwrap();
        let mut child = child.take();
        child.kill().unwrap();
        child.wait().unwrap();
        drop(endpoint);

        let removed = walk_matching_files(
            &dead_ns.namespace.directory.join("nodes"),
            ".details",
            |path| std::fs::remove_file(path).unwrap(),
        );
        assert!(removed > 0);

        dead_ns.cleanup();
        assert_eq!(shm_state_count(&dead_ns.namespace.prefix), 0);
        assert!(!dead_ns.namespace.directory.join("nodes").exists());
        assert!(!dead_ns.namespace.directory.join("services").exists());
        dead_ns.cleanup();

        assert_eq!(shm_state_count(&live_ns.namespace.prefix), live_before);
        let err = cleanup_namespace(&live_ns.namespace).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);

        drop(live_endpoint);
        live_ns.cleanup();
        assert_eq!(shm_state_count(&live_ns.namespace.prefix), 0);
    });
}

#[test]
fn cleanup_namespace_recovers_dead_node_corrupt_service_internal_error() {
    run(async {
        let dead_ns = TestNamespace::new();
        let (an, bn) = names();
        let mut endpoint = IpcEndpoint::open(&an, &bn, dead_ns.options()).unwrap();
        let mut child = ChildGuard(Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "namespace_child", "--nocapture"])
                .env("MFT_NAMESPACE_DIR", &dead_ns.namespace.directory)
                .env("MFT_NAMESPACE_PREFIX", &dead_ns.namespace.prefix)
                .env("MFT_NAMESPACE_A", &an)
                .env("MFT_NAMESPACE_B", &bn)
                .spawn()
                .unwrap(),
        ));
        tokio::time::timeout(Duration::from_secs(5), endpoint.ready())
            .await
            .unwrap()
            .unwrap();
        let mut child = child.take();
        child.kill().unwrap();
        child.wait().unwrap();
        drop(endpoint);

        let corrupted = walk_matching_files(
            &dead_ns.namespace.directory.join("services"),
            ".service",
            |path| {
                std::fs::remove_file(path).unwrap();
                std::fs::write(path, b"corrupt").unwrap();
            },
        );
        assert!(corrupted > 0);

        dead_ns.cleanup();
        assert_eq!(shm_state_count(&dead_ns.namespace.prefix), 0);
        assert!(!dead_ns.namespace.directory.join("nodes").exists());
        assert!(!dead_ns.namespace.directory.join("services").exists());
        dead_ns.cleanup();
    });
}
