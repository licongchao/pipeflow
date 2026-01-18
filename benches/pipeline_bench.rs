use criterion::{Criterion, black_box, criterion_group, criterion_main};
use serde_json::json;

use pipeflow::common::message::Message;
use pipeflow::transform::Transform;
use pipeflow::transform::compute::{ComputeStep, ComputeStepConfig};
use pipeflow::transform::filter::{FilterCondition, FilterOperator, FilterStep, FilterStepConfig};
use pipeflow::transform::pipeline::TransformPipeline;
use pipeflow::transform::remap::{RemapStep, RemapStepConfig};
use pipeflow::transform::step::MultiStep;
use pipeflow::transform::value::FieldMapping;

fn build_pipeline() -> TransformPipeline {
    let filter_cfg = FilterStepConfig::Single(FilterCondition {
        field: "$.active".into(),
        operator: FilterOperator::Eq,
        value: json!(true),
    });
    let filter = FilterStep::new(filter_cfg).unwrap();

    let remap_cfg = RemapStepConfig {
        mappings: vec![
            FieldMapping {
                from: Some("$.data.id".into()),
                value: None,
                to: "$.id".into(),
            },
            FieldMapping {
                from: Some("$.data.value".into()),
                value: None,
                to: "$.value".into(),
            },
        ],
        keep_unmapped: false,
    };
    let remap = RemapStep::new(remap_cfg).unwrap();

    let compute_cfg = ComputeStepConfig {
        expression: "$.value * 2".into(),
        output: "$.computed".into(),
        precision: None,
    };
    let compute = ComputeStep::new(compute_cfg).unwrap();

    TransformPipeline::new(
        "bench_pipeline",
        vec![
            Box::new(filter) as Box<dyn MultiStep>,
            Box::new(remap),
            Box::new(compute),
        ],
    )
}

fn make_msg() -> Message {
    Message::new(
        "bench",
        json!({
            "active": true,
            "data": { "id": 123, "value": 9 },
        }),
    )
}

pub fn bench_pipeline_throughput(c: &mut Criterion) {
    let pipeline = build_pipeline();
    let runtime = tokio::runtime::Runtime::new().unwrap();

    c.bench_function("pipeline_three_steps", |b| {
        b.iter(|| {
            let msg = make_msg();
            let output = runtime.block_on(pipeline.process(msg)).unwrap();
            black_box(output)
        })
    });
}

criterion_group!(benches, bench_pipeline_throughput);
criterion_main!(benches);
