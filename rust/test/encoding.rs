use bytes::Bytes;
use monsterft::{
    Value,
    error::{Code, Error},
    local::{Input, LocalReply, OrderedInput, StartupRequest},
    log::LogEntry,
    protocol::{self, Entry, Execute, Outcome, ScrubRange, ScrubResult},
    storage::Receipt,
    wire,
};

#[test]
fn borrowed_outcome_encoding_preserves_tuple_bytes_and_digest() {
    let values = [
        Value::Nil,
        true.into(),
        (-129).into(),
        u64::MAX.into(),
        Value::F64(1.25),
        Value::Ext(7, vec![1, 2, 3]),
        Value::Map(vec![
            ("b".into(), Value::Binary(vec![31; 65536])),
            ("a".into(), Value::Array(vec!["text".into(), 0.into()])),
        ]),
    ];
    let mut outcomes: Vec<_> = values.into_iter().map(Outcome::Fulfilled).collect();
    for stack in [None, Some(String::new()), Some("shared stack".into())] {
        for code in [None, Some(Code::Other(-100)), Some(Code::RpcIllegal)] {
            outcomes.push(Outcome::Rejected(Error {
                message: "failure".into(),
                code,
                sql_code: Some(-2),
                stack: stack.clone(),
            }));
        }
    }
    // The original dynamic tuple representation is the byte-compatibility oracle.
    let original: Vec<_> = outcomes.iter().map(|o| o.to_value(true)).collect();
    let encoded = wire::encode_payload(&outcomes).unwrap();
    assert_eq!(encoded, wire::encode_payload(&original).unwrap());
    assert_eq!(
        wire::decode_payload::<Vec<Outcome>>(&encoded).unwrap(),
        outcomes
    );
    let without_stacks: Vec<_> = outcomes.iter().map(|o| o.to_value(false)).collect();
    let patchset_hash = wire::checksum(b"patchset");
    let expected = wire::checksum(
        &wire::encode_payload(&(
            2,
            10,
            serde_bytes::Bytes::new(&patchset_hash),
            without_stacks,
        ))
        .unwrap(),
    );
    assert_eq!(
        protocol::digest_cmd(2, 10, &patchset_hash, &outcomes).unwrap(),
        expected
    );
    assert_eq!(
        wire::decode_payload::<Value>(&wire::encode_payload(&outcomes[6]).unwrap()).unwrap(),
        original[6]
    );
}

#[test]
fn binary_vectors_and_hashes_accept_both_wire_and_owned_value_paths() {
    for data in [vec![], vec![0, 255], vec![13; 65536]] {
        let entry = LogEntry {
            term: 2,
            entry: data,
        };
        let payload = wire::encode_payload(&entry).unwrap();
        assert_eq!(wire::decode_payload::<LogEntry>(&payload).unwrap(), entry);
        let value: Value = wire::decode_payload(&payload).unwrap();
        assert_eq!(rmpv::ext::from_value::<LogEntry>(value).unwrap(), entry);
    }
    let execute = Execute {
        repair_complete: None,
        cid: rpc_id("call"),
        tick_count: 4,
        term: 1,
        seq: 2,
        entry_hash: [31; 16],
        items: Some(vec![Bytes::from_static(b"command")]),
        match_index: Some(vec![1, 1, 1]),
        scrub: None,
        defer_commit: None,
    };
    let data = wire::encode_payload(&execute).unwrap();
    assert_eq!(wire::decode_payload::<Execute>(&data).unwrap(), execute);
    assert_eq!(
        rmpv::ext::from_value::<Execute>(wire::decode_payload::<Value>(&data).unwrap()).unwrap(),
        execute
    );
    for receipt in [
        Receipt::empty(),
        Receipt {
            seq: 2,
            entry_hash: Some([1; 16]),
            local_digest: Some([2; 16]),
        },
    ] {
        let data = wire::encode_payload(&receipt).unwrap();
        assert_eq!(wire::decode_payload::<Receipt>(&data).unwrap(), receipt);
        assert_eq!(
            rmpv::ext::from_value::<Receipt>(wire::decode_payload::<Value>(&data).unwrap())
                .unwrap(),
            receipt
        );
    }
}

#[test]
fn binary_fields_remain_strict_about_types_and_lengths() {
    for bad in [
        Value::Array(vec![1.into(); 16]),
        "sixteen-letters!!".into(),
        Value::Nil,
        Value::Binary(vec![]),
        Value::Binary(vec![1; 15]),
        Value::Binary(vec![1; 17]),
    ] {
        let hello = Value::Map(vec![
            ("type".into(), "hello".into()),
            ("cid".into(), rpc_id("call").into()),
            ("seed".into(), bad.clone()),
        ]);
        assert!(
            wire::decode_payload::<StartupRequest>(&wire::encode_payload(&hello).unwrap()).is_err()
        );
        assert!(rmpv::ext::from_value::<StartupRequest>(hello).is_err());
        if !bad.is_nil() {
            let receipt = Value::Map(vec![
                ("seq".into(), 2.into()),
                ("entry_hash".into(), bad.clone()),
                ("local_digest".into(), Value::Nil),
            ]);
            assert!(
                wire::decode_payload::<Receipt>(&wire::encode_payload(&receipt).unwrap()).is_err()
            );
            assert!(rmpv::ext::from_value::<Receipt>(receipt).is_err());
        }
    }
    for bad in [
        Value::Array(vec![0.into(), 255.into()]),
        "bytes".into(),
        Value::Nil,
    ] {
        let entry = Value::Map(vec![
            ("term".into(), 1.into()),
            ("entry".into(), bad.clone()),
        ]);
        assert!(wire::decode_payload::<LogEntry>(&wire::encode_payload(&entry).unwrap()).is_err());
        assert!(rmpv::ext::from_value::<LogEntry>(entry).is_err());
        let cmd = Value::Map(vec![
            ("type".into(), "cmd".into()),
            ("matchIndex".into(), Value::Array(vec![1.into(); 3])),
            ("items".into(), Value::Array(vec![bad])),
        ]);
        assert!(wire::decode_payload::<Entry>(&wire::encode_payload(&cmd).unwrap()).is_err());
        assert!(rmpv::ext::from_value::<Entry>(cmd).is_err());
    }
}

#[test]
fn reconciled_state_is_encoded_as_a_binary_hash() {
    let mut reply = LocalReply::ack(1);
    if let LocalReply::Ack { state, .. } = &mut reply {
        *state = Some([7; 16]);
    }
    let payload = wire::encode_payload(&reply).unwrap();
    let value: Value = wire::decode_payload(&payload).unwrap();
    let state = value
        .as_map()
        .unwrap()
        .iter()
        .find(|(key, _)| key.as_str() == Some("state"))
        .unwrap();
    assert_eq!(state.1, Value::Binary(vec![7; 16]));
    for decoded in [
        wire::decode_payload::<LocalReply>(&payload).unwrap(),
        rmpv::ext::from_value::<LocalReply>(value).unwrap(),
    ] {
        assert!(matches!(decoded, LocalReply::Ack { state: Some(state), .. } if state == [7; 16]));
    }
}

#[test]
fn scrub_commands_encode_standalone_ranges_and_binary_results() {
    let nodes = vec!["a".into(), "b".into(), "c".into()];
    for range in [
        ScrubRange {
            start: 1,
            count: 1,
            cycle_end: 1,
        },
        ScrubRange {
            start: 17,
            count: 16,
            cycle_end: 100,
        },
        ScrubRange {
            start: 97,
            count: 4,
            cycle_end: 100,
        },
        ScrubRange {
            start: 0xffff_fffe,
            count: 1,
            cycle_end: 0xffff_fffe,
        },
    ] {
        let entry = Entry::Cmd {
            repair_complete: None,
            items: vec![],
            match_index: vec![0; 3],
            scrub: Some(range),
        };
        entry.validate(&nodes, 2, 1).unwrap();
        let encoded = wire::encode_payload(&entry).unwrap();
        assert_eq!(wire::decode_payload::<Entry>(&encoded).unwrap(), entry);
        let execute = Execute {
            repair_complete: None,
            cid: rpc_id("scrub"),
            tick_count: 1,
            term: 1,
            seq: 1,
            entry_hash: [1; 16],
            items: Some(vec![]),
            match_index: Some(vec![0; 3]),
            scrub: Some(range),
            defer_commit: None,
        };
        execute.validate().unwrap();
        assert_eq!(
            wire::decode_frame::<Execute>(&wire::encode_frame(&execute).unwrap()).unwrap(),
            execute
        );
        let mut mixed = execute.clone();
        mixed.items = Some(vec![Bytes::from_static(b"application")]);
        assert_eq!(mixed.validate().unwrap_err().code, Some(Code::RpcIllegal));
        let mixed = Entry::Cmd {
            repair_complete: None,
            items: mixed.items.unwrap(),
            match_index: vec![0; 3],
            scrub: Some(range),
        };
        assert_eq!(
            mixed.validate(&nodes, 2, 1).unwrap_err().code,
            Some(Code::MonsterCorrupt)
        );
    }
    for range in [
        ScrubRange {
            start: 0,
            count: 1,
            cycle_end: 100,
        },
        ScrubRange {
            start: 1,
            count: 0,
            cycle_end: 100,
        },
        ScrubRange {
            start: 97,
            count: 5,
            cycle_end: 100,
        },
        ScrubRange {
            start: 101,
            count: 1,
            cycle_end: 100,
        },
        ScrubRange {
            start: 1,
            count: 1,
            cycle_end: u32::MAX,
        },
    ] {
        let entry = Entry::Cmd {
            repair_complete: None,
            items: vec![],
            match_index: vec![0; 3],
            scrub: Some(range),
        };
        assert_eq!(
            entry.validate(&nodes, 2, 1).unwrap_err().code,
            Some(Code::MonsterCorrupt)
        );
        let execute = Execute {
            repair_complete: None,
            cid: rpc_id("scrub"),
            tick_count: 1,
            term: 1,
            seq: 1,
            entry_hash: [1; 16],
            items: Some(vec![]),
            match_index: Some(vec![0; 3]),
            scrub: Some(range),
            defer_commit: None,
        };
        assert_eq!(execute.validate().unwrap_err().code, Some(Code::RpcIllegal));
    }
    let empty = Entry::Cmd {
        repair_complete: None,
        items: vec![],
        match_index: vec![0; 3],
        scrub: None,
    };
    assert_eq!(
        empty.validate(&nodes, 2, 1).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    let result = ScrubResult {
        page_count: 100,
        digest: [7; 16],
    };
    result.validate().unwrap();
    let encoded = wire::encode_payload(&result).unwrap();
    let value: Value = wire::decode_payload(&encoded).unwrap();
    assert!(
        value
            .as_map()
            .unwrap()
            .contains(&("digest".into(), Value::Binary(vec![7; 16])))
    );
    assert_eq!(
        wire::decode_payload::<ScrubResult>(&encoded).unwrap(),
        result
    );
    assert_eq!(rmpv::ext::from_value::<ScrubResult>(value).unwrap(), result);
    for page_count in [0, u32::MAX] {
        assert_eq!(
            ScrubResult {
                page_count,
                digest: [0; 16]
            }
            .validate()
            .unwrap_err()
            .code,
            Some(Code::RpcIllegal)
        );
    }
}

#[test]
fn ordered_start_requires_a_supported_page_count() {
    let make_ready = |page_count: u32| {
        let mut ready = LocalReply::ack(rpc_id("ready"));
        if let LocalReply::Ack {
            page_count: count, ..
        } = &mut ready
        {
            *count = Some(page_count);
        }
        wire::encode_frame(&ready).unwrap()
    };
    for page_count in [1, 4, 0xffff_fffe] {
        let frame = make_ready(page_count);
        let start = OrderedInput {
            cid: rpc_id("start"),
            tick_count: 1,
            timems: 0,
            input: Input::Start {
                frame: frame.clone(),
            },
        };
        let decoded: OrderedInput =
            wire::decode_frame(&wire::encode_frame(&start).unwrap()).unwrap();
        decoded.validate().unwrap();
        assert!(
            matches!(decoded.input, Input::Start { frame: ref got } if got == &frame
                && monsterft::local::decode_start_frame(got).unwrap() == page_count)
        );
    }
    let mut tampered = make_ready(4).to_vec();
    *tampered.last_mut().unwrap() ^= 0xff;
    let bad_checksum = OrderedInput {
        cid: rpc_id("start"),
        tick_count: 1,
        timems: 0,
        input: Input::Start {
            frame: tampered.into(),
        },
    };
    assert_eq!(
        bad_checksum.validate().unwrap_err().code,
        Some(Code::FrameCorrupt)
    );
    for page_count in [0, u32::MAX] {
        let start = OrderedInput {
            cid: rpc_id("start"),
            tick_count: 1,
            timems: 0,
            input: Input::Start {
                frame: make_ready(page_count),
            },
        };
        assert_eq!(start.validate().unwrap_err().code, Some(Code::RpcIllegal));
    }
    let missing = Value::Map(vec![
        ("type".into(), "start".into()),
        ("cid".into(), rpc_id("start").into()),
        ("tickCount".into(), 1.into()),
        ("timems".into(), 0.into()),
    ]);
    assert!(wire::decode_frame::<OrderedInput>(&wire::encode_frame(&missing).unwrap()).is_err());
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}

#[test]
fn repair_hash_vectors_use_binary_values_and_control_commands_remain_distinct() {
    use monsterft::repair::{
        pages::Inventory,
        types::{RepairMessage, RepairOptions},
    };
    let inventory = Inventory {
        page_count: 3,
        hashes: vec![[17; 16], [18; 16]],
    };
    let encoded = wire::encode_payload(&inventory).unwrap();
    assert_eq!(
        wire::decode_payload::<Inventory>(&encoded).unwrap(),
        inventory
    );
    let message: Value = wire::decode_payload(&encoded).unwrap();
    let packed = message
        .as_map()
        .unwrap()
        .iter()
        .find(|(k, _)| k.as_str() == Some("hashes"))
        .map(|(_, v)| v.as_slice().unwrap())
        .unwrap();
    assert_eq!(packed.len(), 32);
    assert_eq!(
        rmpv::ext::from_value::<Inventory>(message).unwrap(),
        inventory
    );
    for bad in [
        Value::Array(vec![Value::Binary(vec![17; 16])]),
        Value::Array(vec![17.into(); 16]),
        Value::Binary(vec![17; 15]),
    ] {
        let message = Value::Map(vec![("pageCount".into(), 3.into()), ("hashes".into(), bad)]);
        assert!(
            wire::decode_payload::<Inventory>(&wire::encode_payload(&message).unwrap()).is_err()
        );
        assert!(rmpv::ext::from_value::<Inventory>(message).is_err());
    }
    let request = RepairMessage::RepairRequest {
        cid: 1,
        term: 2,
        attempt: format!("{:0<32}", "attempt"),
        repair_pages: 2,
    };
    let decoded: RepairMessage =
        wire::decode_frame(&wire::encode_frame(&request).unwrap()).unwrap();
    decoded.validate().unwrap();
    let mut execute = Execute {
        cid: rpc_id("execute"),
        tick_count: 1,
        term: 2,
        seq: 3,
        entry_hash: [7; 16],
        items: Some(vec![]),
        match_index: Some(vec![2; 3]),
        scrub: None,
        repair_complete: Some("A".into()),
        defer_commit: None,
    };
    execute.validate().unwrap();
    let value: Value = wire::decode_payload(&wire::encode_payload(&execute).unwrap()).unwrap();
    assert_eq!(
        value
            .as_map()
            .unwrap()
            .iter()
            .find(|(key, _)| key.as_str() == Some("repairComplete"))
            .unwrap()
            .1
            .as_str(),
        Some("A")
    );
    execute.items = Some(vec![Bytes::from_static(b"user command")]);
    assert_eq!(execute.validate().unwrap_err().code, Some(Code::RpcIllegal));
    execute.items = Some(vec![]);
    execute.scrub = Some(ScrubRange {
        start: 1,
        count: 1,
        cycle_end: 3,
    });
    assert_eq!(execute.validate().unwrap_err().code, Some(Code::RpcIllegal));
    assert_eq!(
        RepairOptions::default(),
        RepairOptions {
            pages: 1_024,
            timeout: std::time::Duration::from_secs(3_600),
        }
    );
    for (pages, timeout, valid) in [
        (0, std::time::Duration::ZERO, true),
        (1, std::time::Duration::from_millis(1), true),
        (0, std::time::Duration::from_millis(1), false),
        (1, std::time::Duration::ZERO, false),
        (1, std::time::Duration::from_micros(500), false),
        (
            1,
            std::time::Duration::from_millis(1) + std::time::Duration::from_nanos(1),
            false,
        ),
    ] {
        assert_eq!(RepairOptions { pages, timeout }.validate().is_ok(), valid);
    }
}

#[test]
fn append_rejects_max_int_seq_p() {
    use monsterft::rpc::Rpc;
    let hb = Rpc::Append {
        cid: 1,
        term: 1,
        term_p: 0,
        seq_p: i64::MAX,
        commit_seq: 0,
        data: None,
        repl_cancelled: Some(false),
    };
    let value: Value = wire::decode_payload(&wire::encode_payload(&hb).unwrap()).unwrap();
    assert_eq!(Rpc::parse(value).unwrap_err().code, Some(Code::RpcIllegal));
}
