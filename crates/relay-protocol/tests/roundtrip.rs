use relay_protocol::{Command, Request, VERSION};
use serde_json::{Value, json};

fn next(seed: &mut u64) -> usize {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*seed >> 32) as usize
}

fn canonicalize(bytes: &[u8]) -> Option<Value> {
    let request: Request = serde_json::from_slice(bytes).ok()?;
    let canonical = serde_json::to_value(&request).unwrap();
    let parsed: Request = serde_json::from_value(canonical.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), canonical);
    Some(canonical)
}

#[test]
fn seeded_codec_properties_and_bounded_byte_mutations() {
    let mut seed = 0x52454c41594442;
    let mut rejected = 0;
    let mut accepted = 0;
    for iteration in 0..2048 {
        let marker = next(&mut seed);
        let field = format!("doc-{marker}-例");
        let request = Request {
            version: VERSION,
            request_id: format!("req-{iteration}"),
            command: match marker % 4 {
                0 => Command::Get {
                    collection: "notes".into(),
                    id: field,
                },
                1 => Command::TenantDocuments {
                    collection: "notes".into(),
                    id: field,
                    partitions: vec!["default".into(), "team".into()],
                },
                2 => Command::EphemeralSet {
                    key: field,
                    value: json!({"item": marker, "enabled": true}),
                    ttl_ms: 50 + (next(&mut seed) % 500) as u64,
                    expected_version: None,
                },
                _ => Command::List {
                    collection: "notes".into(),
                    after_id: Some(field),
                    limit: 4,
                },
            },
        };
        let valid = serde_json::to_vec(&request).unwrap();
        assert_eq!(
            canonicalize(&valid),
            Some(serde_json::to_value(request).unwrap())
        );
        let mut changed = valid;
        let offset = next(&mut seed) % changed.len();
        let byte = next(&mut seed) as u8;
        changed[offset] = byte;
        if canonicalize(&changed).is_some() {
            accepted += 1;
        } else {
            rejected += 1;
        }
    }
    assert!(rejected > 0 && accepted > 0);
}
