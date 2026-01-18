use criterion::{Criterion, black_box, criterion_group, criterion_main};
use serde_json::json;

use pipeflow::common::message::Message;
use pipeflow::transform::step::Step;
mod filter_benchmark {
    use super::*;

    fn make_msg(payload: serde_json::Value) -> Message {
        Message::new("bench", payload)
    }

    pub fn bench_filter_simple(c: &mut Criterion) {
        use pipeflow::transform::filter::{
            FilterCondition, FilterOperator, FilterStep, FilterStepConfig,
        };

        let config = FilterStepConfig::Single(FilterCondition {
            field: "$.status".into(),
            operator: FilterOperator::Eq,
            value: json!("active"),
        });
        let step = FilterStep::new(config).unwrap();

        c.bench_function("filter_simple_eq", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"status": "active", "value": 100}));
                black_box(step.process(msg))
            })
        });
    }

    pub fn bench_filter_multi_condition(c: &mut Criterion) {
        use pipeflow::transform::filter::{
            FilterCondition, FilterMode, FilterOperator, FilterStep, FilterStepConfig,
        };

        let config = FilterStepConfig::Multi {
            mode: FilterMode::And,
            conditions: vec![
                FilterCondition {
                    field: "$.status".into(),
                    operator: FilterOperator::Eq,
                    value: json!("active"),
                },
                FilterCondition {
                    field: "$.score".into(),
                    operator: FilterOperator::Ge,
                    value: json!(50),
                },
            ],
        };
        let step = FilterStep::new(config).unwrap();

        c.bench_function("filter_multi_and", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"status": "active", "score": 75}));
                black_box(step.process(msg))
            })
        });
    }
}

mod compute_benchmark {
    use super::*;

    fn make_msg(payload: serde_json::Value) -> Message {
        Message::new("bench", payload)
    }

    pub fn bench_compute_simple(c: &mut Criterion) {
        use pipeflow::transform::compute::{ComputeStep, ComputeStepConfig};

        let config = ComputeStepConfig {
            expression: "$.a + $.b * 2".into(),
            output: "$.result".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();

        c.bench_function("compute_arithmetic", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"a": 10.0, "b": 5.0}));
                black_box(step.process(msg))
            })
        });
    }

    pub fn bench_compute_comparison(c: &mut Criterion) {
        use pipeflow::transform::compute::{ComputeStep, ComputeStepConfig};

        let config = ComputeStepConfig {
            expression: "$.value > 100 && $.flag == true".into(),
            output: "$.alert".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();

        c.bench_function("compute_logical", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"value": 150, "flag": true}));
                black_box(step.process(msg))
            })
        });
    }
}

mod remap_benchmark {
    use super::*;

    fn make_msg(payload: serde_json::Value) -> Message {
        Message::new("bench", payload)
    }

    pub fn bench_remap_simple(c: &mut Criterion) {
        use pipeflow::transform::remap::{RemapStep, RemapStepConfig};
        use pipeflow::transform::value::FieldMapping;

        let config = RemapStepConfig {
            mappings: vec![
                FieldMapping {
                    from: Some("$.data.id".into()),
                    value: None,
                    to: "$.id".into(),
                },
                FieldMapping {
                    from: Some("$.data.name".into()),
                    value: None,
                    to: "$.name".into(),
                },
            ],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        c.bench_function("remap_two_fields", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"data": {"id": 123, "name": "test"}}));
                black_box(step.process(msg))
            })
        });
    }

    pub fn bench_remap_template(c: &mut Criterion) {
        use pipeflow::transform::remap::{RemapStep, RemapStepConfig};
        use pipeflow::transform::value::FieldMapping;

        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("Hello {{ $.name }}, your score is {{ $.score }}".into()),
                value: None,
                to: "$.greeting".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        c.bench_function("remap_template", |b| {
            b.iter(|| {
                let msg = make_msg(json!({"name": "Alice", "score": 95}));
                black_box(step.process(msg))
            })
        });
    }
}

criterion_group!(
    benches,
    filter_benchmark::bench_filter_simple,
    filter_benchmark::bench_filter_multi_condition,
    compute_benchmark::bench_compute_simple,
    compute_benchmark::bench_compute_comparison,
    remap_benchmark::bench_remap_simple,
    remap_benchmark::bench_remap_template,
);
criterion_main!(benches);
