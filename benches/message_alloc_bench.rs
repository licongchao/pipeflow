use criterion::{Criterion, black_box, criterion_group, criterion_main};
use serde_json::json;

use pipeflow::common::message::Message;

pub fn bench_message_alloc(c: &mut Criterion) {
    let payload = json!({
        "user": { "id": 42, "name": "alice" },
        "active": true,
        "score": 98.7,
    });

    c.bench_function("message_new", |b| {
        b.iter(|| {
            let msg = Message::new("bench", payload.clone());
            black_box(msg)
        })
    });

    let base = Message::new("bench", payload);
    c.bench_function("message_derive", |b| {
        b.iter(|| {
            let msg = base.derive("derived", json!({ "child": true }));
            black_box(msg)
        })
    });
}

criterion_group!(benches, bench_message_alloc);
criterion_main!(benches);
