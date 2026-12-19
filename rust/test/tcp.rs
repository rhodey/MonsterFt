use bytes::Bytes;
use monsterft::net::{
    tcp::{self, FrameOptions, FrameReader},
    tcpcluster::{TcpCluster, TcpOptions, TcpPeer, TcpSender},
};
use std::{
    cell::Cell,
    collections::BTreeMap,
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr},
    rc::Rc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn run(future: impl Future<Output = ()>) {
    static PORT_ALLOCATION: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = PORT_ALLOCATION.lock().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, async {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .unwrap()
    });
}
fn options() -> TcpOptions {
    TcpOptions {
        bind_host: IpAddr::V4(Ipv4Addr::LOCALHOST),
        reconnect_delay: Duration::from_millis(10),
        connect_timeout: Duration::from_millis(200),
        ..TcpOptions::default()
    }
}
fn peers(ids: &[&str]) -> BTreeMap<String, TcpPeer> {
    let mut reservations = Vec::new();
    let mut result = BTreeMap::new();
    for id in ids {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        reservations.push(listener);
        result.insert(
            (*id).into(),
            TcpPeer {
                host: "127.0.0.1".into(),
                port,
            },
        );
    }
    result
}
async fn connected(sender: &TcpSender, peers: &[&str]) {
    while !peers.iter().all(|peer| sender.connected(peer)) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[test]
fn framing_empty_fragmented_combined_and_cancelled_read() {
    run(async {
        let (mut writer, reader) = tokio::io::duplex(64);
        let mut reader = FrameReader::new(reader, 32).unwrap();
        let mut stream = Vec::new();
        stream.extend_from_slice(&tcp::encode_header(3));
        stream.extend_from_slice(b"abc");
        stream.extend_from_slice(&tcp::encode_header(0));
        stream.extend_from_slice(&tcp::encode_header(1));
        stream.push(b'x');
        writer.write_all(&stream[..2]).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(5), reader.recv())
                .await
                .is_err()
        );
        writer.write_all(&stream[2..]).await.unwrap();
        assert_eq!(
            reader.recv().await.unwrap(),
            Some(Bytes::from_static(b"abc"))
        );
        assert_eq!(reader.recv().await.unwrap(), Some(Bytes::new()));
        assert_eq!(reader.recv().await.unwrap(), Some(Bytes::from_static(b"x")));
        writer.shutdown().await.unwrap();
        assert!(reader.recv().await.unwrap().is_none());
    });
}
#[test]
fn framing_checks_length_before_payload_and_detects_partial_eof() {
    run(async {
        let (mut writer, reader) = tokio::io::duplex(16);
        let mut reader = FrameReader::new(reader, 3).unwrap();
        writer.write_all(&tcp::encode_header(4)).await.unwrap();
        assert_eq!(
            reader.recv().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        // Any single-bit flip in the 8-byte header is rejected immediately without reading body.
        assert_eq!(tcp::frame_header_check(0), 0xe139_11d7);
        for bit in 0..64usize {
            let (mut writer, reader) = tokio::io::duplex(16);
            let mut reader = FrameReader::new(reader, 64 * 1024 * 1024).unwrap();
            let mut header = tcp::encode_header(200);
            header[bit / 8] ^= 1 << (bit % 8);
            writer.write_all(&header).await.unwrap();
            let err = reader.recv().await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(err.to_string(), "frame header checksum differs");
        }
        let (mut writer, reader) = tokio::io::duplex(16);
        let mut reader = FrameReader::new(reader, 20).unwrap();
        writer.write_all(&tcp::encode_header(5)).await.unwrap();
        writer.write_all(&[1, 2]).await.unwrap();
        writer.shutdown().await.unwrap();
        assert!(reader.recv().await.is_err());
    });
}
#[test]
fn partial_vectored_writes_preserve_exact_bytes() {
    run(async {
        let (mut writer, mut reader) = tokio::io::duplex(1);
        let frame = vec![29; 4096];
        let send = async {
            tcp::write_frame(&mut writer, &frame, 4096).await.unwrap();
            writer.shutdown().await.unwrap();
        };
        let recv = async {
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(&bytes[..tcp::HEADER_BYTES], &tcp::encode_header(4096));
            assert_eq!(&bytes[tcp::HEADER_BYTES..], &frame);
        };
        tokio::join!(send, recv);
    });
}
#[test]
fn arbitrary_membership_routes_all_pairs_without_greetings() {
    run(async {
        let members = peers(&["zebra", "alpha", "middle"]);
        let mut a = TcpCluster::open("alpha", members.clone(), options())
            .await
            .unwrap();
        let mut m = TcpCluster::open("middle", members.clone(), options())
            .await
            .unwrap();
        let mut z = TcpCluster::open("zebra", members, options()).await.unwrap();
        connected(&a.sender(), &["middle", "zebra"]).await;
        connected(&m.sender(), &["alpha", "zebra"]).await;
        connected(&z.sender(), &["alpha", "middle"]).await;
        a.sender()
            .send("middle", Bytes::from_static(b"a-m"))
            .unwrap();
        m.sender()
            .send("zebra", Bytes::from_static(b"m-z"))
            .unwrap();
        z.sender().send("alpha", Bytes::new()).unwrap();
        assert_eq!(m.recv().await.unwrap(), Some(Bytes::from_static(b"a-m")));
        assert_eq!(z.recv().await.unwrap(), Some(Bytes::from_static(b"m-z")));
        assert_eq!(a.recv().await.unwrap(), Some(Bytes::new()));
        a.close().await.unwrap();
        m.close().await.unwrap();
        z.close().await.unwrap();
    });
}
#[test]
fn open_is_local_and_delayed_peer_reconnects() {
    run(async {
        let members = peers(&["a", "b"]);
        let mut a = TcpCluster::open("a", members.clone(), options())
            .await
            .unwrap();
        assert!(
            !a.sender()
                .send("b", Bytes::from_static(b"drop before connection"))
                .unwrap()
        );
        let mut b = TcpCluster::open("b", members.clone(), options())
            .await
            .unwrap();
        connected(&a.sender(), &["b"]).await;
        a.sender().send("b", Bytes::from_static(b"first")).unwrap();
        assert_eq!(
            b.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"first")
        );
        b.close().await.unwrap();
        while a.sender().connected("b") {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            !a.sender()
                .send("b", Bytes::from_static(b"drop between connections"))
                .unwrap()
        );
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        connected(&a.sender(), &["b"]).await;
        a.sender().send("b", Bytes::from_static(b"second")).unwrap();
        assert_eq!(
            b.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"second")
        );
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}
#[test]
fn overlapping_connections_both_deliver_to_one_listener() {
    run(async {
        let members = peers(&["a", "b"]);
        let address = (Ipv4Addr::LOCALHOST, members["b"].port);
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        let mut first = TcpStream::connect(address).await.unwrap();
        let mut second = TcpStream::connect(address).await.unwrap();
        tcp::write_frame(&mut second, b"second", 100).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), Some(Bytes::from_static(b"second")));
        tcp::write_frame(&mut first, b"first", 100).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), Some(Bytes::from_static(b"first")));
        first.shutdown().await.unwrap();
        tcp::write_frame(&mut second, b"again", 100).await.unwrap();
        assert_eq!(b.recv().await.unwrap(), Some(Bytes::from_static(b"again")));
        b.close().await.unwrap();
    });
}
#[test]
fn malformed_peer_warns_without_stopping_local_transport() {
    run(async {
        let members = peers(&["a", "b"]);
        let address = (Ipv4Addr::LOCALHOST, members["b"].port);
        let opts = TcpOptions {
            frames: FrameOptions {
                max_frame_bytes: 8,
                ..FrameOptions::default()
            },
            ..options()
        };
        let mut b = TcpCluster::open("b", members, opts).await.unwrap();
        let warned = Rc::new(Cell::new(false));
        let record = warned.clone();
        b.sender().on_warn(move |error| {
            if error.kind() == io::ErrorKind::InvalidData {
                record.set(true);
            }
        });
        let mut bad = TcpStream::connect(address).await.unwrap();
        bad.write_all(&tcp::encode_header(9)).await.unwrap();
        let mut byte = [0];
        assert_eq!(bad.read(&mut byte).await.unwrap(), 0);
        while !warned.get() {
            tokio::task::yield_now().await;
        }
        assert!(b.is_open());
        let mut good = TcpStream::connect(address).await.unwrap();
        tcp::write_frame(&mut good, b"good", 8).await.unwrap();
        assert_eq!(
            b.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"good")
        );
        b.close().await.unwrap();
    });
}
#[test]
fn occupied_member_port_fails_open() {
    run(async {
        let members = peers(&["a", "b", "c"]);
        let _occupied = TcpListener::bind((Ipv4Addr::LOCALHOST, members["a"].port))
            .await
            .unwrap();
        assert!(TcpCluster::open("a", members, options()).await.is_err());
    });
}
#[test]
fn queue_budget_includes_prefix_until_write_completion() {
    run(async {
        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_queued_bytes = 12;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let sender = a.sender();
        assert!(sender.send("b", Bytes::from_static(b"1234")).unwrap());
        assert_eq!(sender.queued_bytes("b"), 12);
        assert!(!sender.send("b", Bytes::new()).unwrap());
        assert!(a.is_open());
        assert_eq!(
            b.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"1234")
        );
        while sender.queued_bytes("b") != 0 {
            tokio::task::yield_now().await;
        }
        assert!(sender.send("b", Bytes::new()).unwrap());
        assert!(b.recv().await.unwrap().unwrap().is_empty());
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}
#[test]
fn listener_panic_stops_helper_and_later_error_listeners_run() {
    run(async {
        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_queued_bytes = 8;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let sender = a.sender();
        let recorded = Rc::new(Cell::new(false));
        let seen = recorded.clone();
        sender.on_warn(|_| panic!("deliberate warning listener panic"));
        sender.on_error(|_| panic!("deliberate error listener panic"));
        sender.on_error(move |_| seen.set(true));
        assert!(
            !sender
                .send("b", Bytes::from_static(b"too big for queue"))
                .unwrap()
        );
        assert!(a.is_stopped());
        assert!(recorded.get());
        assert!(a.failure().await.to_string().contains("listener"));
        a.close().await.unwrap();
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}
#[test]
fn stop_cancels_dialing_without_reporting_terminal_failure() {
    run(async {
        let members = peers(&["a", "b"]);
        let mut a = TcpCluster::open("a", members, options()).await.unwrap();
        let failure = a.failure();
        a.stop();
        assert!(a.recv().await.unwrap().is_none());
        a.close().await.unwrap();
        a.close().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), failure)
                .await
                .is_err()
        );
        assert!(a.sender().send("b", Bytes::new()).is_err());
    });
}
#[test]
fn connection_carries_raw_length_then_payload() {
    run(async {
        let members = peers(&["a", "b"]);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, members["b"].port))
            .await
            .unwrap();
        let mut a = TcpCluster::open("a", members, options()).await.unwrap();
        let (mut socket, _) = listener.accept().await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let mut byte = [0];
        assert!(
            tokio::time::timeout(Duration::from_millis(10), socket.read(&mut byte))
                .await
                .is_err()
        );
        a.sender().send("b", Bytes::from_static(b"abc")).unwrap();
        let mut frame = [0; tcp::HEADER_BYTES + 3];
        socket.read_exact(&mut frame).await.unwrap();
        assert_eq!(&frame[..tcp::HEADER_BYTES], &tcp::encode_header(3));
        assert_eq!(&frame[tcp::HEADER_BYTES..], b"abc");
        a.close().await.unwrap();
    });
}

#[test]
fn dropped_close_waiter_keeps_cleanup_owned() {
    run(async {
        let members = peers(&["a", "b"]);
        let base = members["a"].port;
        let mut a = TcpCluster::open("a", members, options()).await.unwrap();
        drop(a.close());
        assert!(a.is_stopped());
        a.close().await.unwrap();
        let _listener = TcpListener::bind((Ipv4Addr::LOCALHOST, base))
            .await
            .unwrap();
    });
}

#[test]
fn reconnect_never_replays_old_connection_queue() {
    run(async {
        let members = peers(&["a", "b"]);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, members["b"].port))
            .await
            .unwrap();
        let mut a = TcpCluster::open("a", members, options()).await.unwrap();
        let (mut first, _) = listener.accept().await.unwrap();
        connected(&a.sender(), &["b"]).await;
        // A reverse frame is illegal on this one-way connection. Some old sends may
        // reach that old socket; none may appear on its replacement.
        tcp::write_frame(&mut first, b"reverse", 100).await.unwrap();
        for _ in 0..10 {
            let _ = a.sender().send("b", Bytes::from(vec![1; 4096])).unwrap();
        }
        let (mut replacement, _) = listener.accept().await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let mut byte = [0];
        assert!(
            tokio::time::timeout(Duration::from_millis(20), replacement.read(&mut byte))
                .await
                .is_err()
        );
        a.sender().send("b", Bytes::from_static(b"new")).unwrap();
        let mut frame = [0; tcp::HEADER_BYTES + 3];
        replacement.read_exact(&mut frame).await.unwrap();
        assert_eq!(&frame[..tcp::HEADER_BYTES], &tcp::encode_header(3));
        assert_eq!(&frame[tcp::HEADER_BYTES..], b"new");
        a.close().await.unwrap();
    });
}

#[test]
fn inbound_connection_limit_and_single_byte_outgoing_rejection() {
    run(async {
        struct EnvGuard(Option<std::ffi::OsString>);
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                // SAFETY: `run()` holds PORT_ALLOCATION mutex serializing test execution.
                unsafe {
                    match &self.0 {
                        Some(v) => std::env::set_var("FT_NET_MAX_CONNECTIONS", v),
                        None => std::env::remove_var("FT_NET_MAX_CONNECTIONS"),
                    }
                }
            }
        }
        let _guard = EnvGuard(std::env::var_os("FT_NET_MAX_CONNECTIONS"));
        // SAFETY: `run()` holds PORT_ALLOCATION mutex serializing test execution.
        unsafe { std::env::set_var("FT_NET_MAX_CONNECTIONS", "2") };

        let members = peers(&["a", "b"]);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, members["b"].port))
            .await
            .unwrap();
        let mut a = TcpCluster::open("a", members.clone(), options())
            .await
            .unwrap();
        let warnings = Rc::new(std::cell::RefCell::new(Vec::<String>::new()));
        let seen = warnings.clone();
        a.sender()
            .on_warn(move |err| seen.borrow_mut().push(err.to_string()));

        // A single unexpected byte on an outgoing socket immediately closes and triggers reconnect.
        let (mut first_out, _) = listener.accept().await.unwrap();
        connected(&a.sender(), &["b"]).await;
        first_out.write_all(&[0x42]).await.unwrap();
        let mut buf = [0u8; 1];
        assert_eq!(first_out.read(&mut buf).await.unwrap(), 0);
        let (_second_out, _) = listener.accept().await.unwrap();

        // Cap concurrent inbound TCP connections to max_connections = 2.
        let addr = (Ipv4Addr::LOCALHOST, members["a"].port);
        let s1 = TcpStream::connect(addr).await.unwrap();
        let s2 = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let mut s3 = TcpStream::connect(addr).await.unwrap();
        assert_eq!(s3.read(&mut buf).await.unwrap(), 0);
        assert!(
            warnings
                .borrow()
                .iter()
                .any(|msg| msg.contains("incoming connection limit")),
            "expected inbound connection limit warning, got: {:?}",
            warnings.borrow()
        );
        drop(s1);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let mut s4 = TcpStream::connect(addr).await.unwrap();
        tcp::write_frame(&mut s4, b"after-free", 100).await.unwrap();
        assert_eq!(
            a.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"after-free")
        );
        drop(s2);
        drop(s4);
        a.close().await.unwrap();
    });
}

#[test]
fn frame_reader_incremental_and_message_count_limit() {
    run(async {
        // Spoofed 16 MiB length followed by short EOF fails cleanly without pre-allocating 16 MiB.
        let (mut client, server) = tokio::io::duplex(64);
        let mut reader = FrameReader::new(server, 16 * 1024 * 1024).unwrap();
        client
            .write_all(&tcp::encode_header(16 * 1024 * 1024))
            .await
            .unwrap();
        client.write_all(b"tiny").await.unwrap();
        drop(client);
        let err = reader.recv().await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);

        // Large (> 64 KiB) frame mixed with pipelined small frames round-trips cleanly.
        let (mut writer, reader) = tokio::io::duplex(4096);
        let mut reader = FrameReader::new(reader, 256 * 1024).unwrap();
        let big = vec![0xab; 90 * 1024];
        let big_expected = big.clone();
        let send = async move {
            tcp::write_frame(&mut writer, b"before", 256 * 1024)
                .await
                .unwrap();
            tcp::write_frame(&mut writer, &big, 256 * 1024)
                .await
                .unwrap();
            tcp::write_frame(&mut writer, b"after", 256 * 1024)
                .await
                .unwrap();
            writer.shutdown().await.unwrap();
        };
        let recv = async {
            assert_eq!(
                reader.recv().await.unwrap(),
                Some(Bytes::from_static(b"before"))
            );
            assert_eq!(
                reader.recv().await.unwrap(),
                Some(Bytes::from(big_expected))
            );
            assert_eq!(
                reader.recv().await.unwrap(),
                Some(Bytes::from_static(b"after"))
            );
            assert_eq!(reader.recv().await.unwrap(), None);
        };
        tokio::join!(send, recv);

        // Outgoing queue enforces max_queued_messages even when byte budget has room.
        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_queued_bytes = 1024 * 1024;
        opts.frames.max_queued_messages = 2;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let sender = a.sender();
        assert!(sender.send("b", Bytes::from_static(b"1")).unwrap());
        assert!(sender.send("b", Bytes::from_static(b"2")).unwrap());
        assert!(!sender.send("b", Bytes::from_static(b"3")).unwrap());
        assert_eq!(b.recv().await.unwrap().unwrap(), Bytes::from_static(b"1"));
        assert_eq!(b.recv().await.unwrap().unwrap(), Bytes::from_static(b"2"));
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}

#[test]
fn stalled_body_timeout_releases_inbound_budget_for_healthy_peer() {
    run(async {
        struct EnvGuard(Option<std::ffi::OsString>);
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                // SAFETY: `run()` holds PORT_ALLOCATION mutex serializing test execution.
                unsafe {
                    match &self.0 {
                        Some(v) => std::env::set_var("FT_NET_BODY_TIMEOUT_MS", v),
                        None => std::env::remove_var("FT_NET_BODY_TIMEOUT_MS"),
                    }
                }
            }
        }
        let _guard = EnvGuard(std::env::var_os("FT_NET_BODY_TIMEOUT_MS"));
        // SAFETY: `run()` holds PORT_ALLOCATION mutex serializing test execution.
        unsafe { std::env::set_var("FT_NET_BODY_TIMEOUT_MS", "50") };

        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_frame_bytes = 256;
        opts.inbound_bytes = 264;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let addr = (Ipv4Addr::LOCALHOST, members["a"].port);

        // Stalled peer sends a 256-byte header, pinning 100% of inbound_bytes, then sends nothing.
        let mut stalled = TcpStream::connect(addr).await.unwrap();
        stalled.write_all(&tcp::encode_header(256)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Healthy peer sends a small frame while budget is pinned; must arrive once stalled peer times out.
        let mut healthy = TcpStream::connect(addr).await.unwrap();
        tcp::write_frame(&mut healthy, b"recovered", 256)
            .await
            .unwrap();
        assert_eq!(
            a.recv().await.unwrap().unwrap(),
            Bytes::from_static(b"recovered")
        );
        let mut buf = [0u8; 1];
        assert_eq!(stalled.read(&mut buf).await.unwrap(), 0);
        drop(healthy);
        a.close().await.unwrap();
    });
}

#[test]
fn mixed_size_budget_waiters_reentrant_warn_and_recv_after_stop() {
    run(async {
        // Mixed-size inbound budget waiters: freeing space for a small waiter wakes it even if
        // an earlier waiter needs more bytes than are currently free.
        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_frame_bytes = 200;
        opts.inbound_bytes = 208;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let addr = (Ipv4Addr::LOCALHOST, members["a"].port);

        let mut filler = TcpStream::connect(addr).await.unwrap();
        tcp::write_frame(&mut filler, &[1u8; 100], 200)
            .await
            .unwrap();
        tcp::write_frame(&mut filler, &[2u8; 80], 200)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut big = TcpStream::connect(addr).await.unwrap();
        tcp::write_frame(&mut big, &[3u8; 160], 200).await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;

        let mut small = TcpStream::connect(addr).await.unwrap();
        tcp::write_frame(&mut small, &[4u8; 50], 200).await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Drain 100-byte frame -> 120 bytes free: NOT enough for `big` (164), enough for `small` (54).
        assert_eq!(a.recv().await.unwrap().unwrap().len(), 100);
        // Next frame is the already-queued 80-byte frame, followed by `small` (50) and `big` (160).
        let mut rest = vec![
            a.recv().await.unwrap().unwrap().len(),
            a.recv().await.unwrap().unwrap().len(),
            a.recv().await.unwrap().unwrap().len(),
        ];
        rest.sort();
        assert_eq!(rest, vec![50, 80, 160]);
        drop(filler);
        drop(big);
        drop(small);
        a.close().await.unwrap();

        // Re-entrant warn listener (calling send on a full queue) must not panic or fatal TcpCluster.
        let members = peers(&["a", "b"]);
        let mut opts = options();
        opts.frames.max_queued_bytes = 8;
        let mut a = TcpCluster::open("a", members.clone(), opts).await.unwrap();
        let mut b = TcpCluster::open("b", members, options()).await.unwrap();
        connected(&a.sender(), &["b"]).await;
        let sender = a.sender();
        let nested = sender.clone();
        let warned = Rc::new(Cell::new(0usize));
        let count = warned.clone();
        sender.on_warn(move |_| {
            let n = count.get() + 1;
            count.set(n);
            if n == 1 {
                let _ = nested.send("b", Bytes::from_static(b"nested-overflow"));
            }
        });
        assert!(!sender.send("b", Bytes::from_static(b"overflow")).unwrap());
        assert_eq!(warned.get(), 1);
        assert!(a.is_open());
        assert!(!a.is_stopped());

        // Listener removal works across TcpSender and TcpCluster.
        let extra = Rc::new(Cell::new(0usize));
        let extra_hit = extra.clone();
        let w_id = a.on_warn(move |_| extra_hit.set(extra_hit.get() + 1));
        assert!(sender.off(w_id));
        assert!(!a.off(w_id));
        let err_id = sender.on_error(|_| {});
        assert!(a.off(err_id));
        assert!(!sender.send("b", Bytes::from_static(b"overflow2")).unwrap());
        assert_eq!(extra.get(), 0);

        // recv() must not deliver buffered frames after stop().
        assert!(b.sender().send("a", Bytes::from_static(b"queued")).unwrap());
        tokio::time::sleep(Duration::from_millis(20)).await;
        a.stop();
        assert!(a.recv().await.unwrap().is_none());
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}

#[test]
fn inbound_bytes_validation_requires_full_header_budget() {
    run(async {
        let members = peers(&["a", "b"]);
        let mut bad = options();
        bad.frames.max_frame_bytes = 64;
        bad.frames.max_queued_bytes = 128;
        bad.inbound_bytes = 64 + tcp::HEADER_BYTES - 1;
        assert_eq!(
            TcpCluster::open("a", members.clone(), bad)
                .await
                .err()
                .map(|e| e.kind()),
            Some(io::ErrorKind::InvalidInput)
        );

        let mut exact = options();
        exact.frames.max_frame_bytes = 64;
        exact.frames.max_queued_bytes = 128;
        exact.inbound_bytes = 64 + tcp::HEADER_BYTES;
        let mut a = TcpCluster::open("a", members.clone(), exact).await.unwrap();
        let mut b_opts = options();
        b_opts.frames.max_frame_bytes = 64;
        b_opts.frames.max_queued_bytes = 128;
        b_opts.inbound_bytes = 64 + tcp::HEADER_BYTES;
        let mut b = TcpCluster::open("b", members, b_opts).await.unwrap();
        connected(&b.sender(), &["a"]).await;
        let payload = Bytes::from(vec![0xabu8; 64]);
        assert!(b.sender().send("a", payload.clone()).unwrap());
        assert_eq!(a.recv().await.unwrap(), Some(payload));
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
}
