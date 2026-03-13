use std::fs::File;
use std::io::Write;
use std::time::Duration;

use tempfile::tempdir;

use super::*;

fn assert_valid_config(yaml: &str) -> Config {
    let config = Config::from_yaml(yaml).expect("Failed to parse YAML");
    config.validate().expect("Config validation failed");
    config
}

fn assert_invalid_config(yaml: &str, expected_error_part: &str) {
    let config = Config::from_yaml(yaml).expect("Failed to parse YAML");
    let err = config
        .validate()
        .expect_err("Expected validation error but got success");
    assert!(
        err.to_string().contains(expected_error_part),
        "Error message '{}' did not contain '{}'",
        err,
        expected_error_part
    );
}

#[test]
fn test_from_yaml_valid() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert_eq!(config.pipeline.sources.len(), 1);
    assert_eq!(config.pipeline.sinks.len(), 1);
}

#[test]
fn test_from_yaml_invalid() {
    let yaml = "invalid: [yaml: content";
    assert!(Config::from_yaml(yaml).is_err());
}

#[test]
fn test_validate_duplicate_source_id() {
    let yaml = r#"
pipeline:
  sources:
    - id: dup
      type: http_client
      to: [sink1]
    - id: dup
      type: http_client
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "Duplicate source ID");
}

#[test]
fn test_validate_duplicate_transform_id() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [dup]
  transforms:
    - id: dup
      to: [sink1]
    - id: dup
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "Duplicate transform ID");
}

#[test]
fn test_validate_duplicate_sink_id() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [dup]
  sinks:
    - id: dup
      type: console
    - id: dup
      type: console
"#;
    assert_invalid_config(yaml, "Duplicate sink ID");
}

#[test]
fn test_validate_unknown_target_source() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [missing]
"#;
    assert_invalid_config(yaml, "unknown target");
}

#[test]
fn test_validate_unknown_target_transform() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [missing]
"#;
    assert_invalid_config(yaml, "unknown target");
}

#[test]
fn test_validate_self_target_rejected() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [t1]
"#;
    assert_invalid_config(yaml, "cannot target itself");
}

#[test]
fn test_validate_transform_chain() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [t2]
    - id: t2
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_valid_config(yaml);
}

#[test]
fn test_validate_transform_chain_with_fanout() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [t2, t3]
    - id: t2
      to: [sink1]
    - id: t3
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_valid_config(yaml);
}

#[test]
fn test_validate_source_requires_to() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: []
"#;
    assert_invalid_config(yaml, "has no 'to' targets defined");
}

#[test]
fn test_validate_transform_requires_to() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: []
"#;
    assert_invalid_config(yaml, "has no 'to' targets defined");
}

#[test]
fn test_validate_transform_allows_empty_steps() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [sink1]
      steps: []
  sinks:
    - id: sink1
      type: console
"#;
    assert_valid_config(yaml);
}

#[test]
fn test_validate_unused_transform() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
  transforms:
    - id: t1
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "Transform 't1' is not used");
}

#[test]
fn test_validate_unused_sink() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
  sinks:
    - id: sink1
      type: console
    - id: unused
      type: console
"#;
    assert_invalid_config(yaml, "Sink 'unused' is not used");
}

#[test]
fn test_validate_cycle_detection() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [t2]
    - id: t2
      to: [t1]
"#;
    assert_invalid_config(yaml, "Cycle detected");
}

#[test]
fn test_validate_internal_id_reserved() {
    let yaml = r#"
pipeline:
  sources:
    - id: internal::event
      type: http_client
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "reserved for internal use");
}

#[test]
fn test_internal_channel_can_target_sink() {
    let yaml = r#"
pipeline:
  internal:
    event:
      to: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    assert_valid_config(yaml);
}

#[test]
fn test_internal_channel_unknown_target_rejected() {
    let yaml = r#"
pipeline:
  internal:
    audit:
      to: [missing]
"#;
    assert_invalid_config(yaml, "unknown target");
}

#[test]
fn test_switch_step_targets_must_be_subset_of_transform_to() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [sink1]
      steps:
        - type: switch
          config:
            routes:
              - when:
                  field: "$.status"
                  operator: eq
                  value: "ok"
                to: [sink2]
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "switch step route");
}

#[test]
fn test_system_config_default() {
    let cfg = SystemConfig::default();
    assert_eq!(cfg.channel_size(), 256);
    assert_eq!(cfg.shutdown_timeout(), Duration::from_secs(5));
}

#[test]
fn test_system_config_serde() {
    let yaml = r#"
channel_size: 512
shutdown_timeout: 8s
"#;
    let cfg: SystemConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.channel_size(), 512);
    assert_eq!(cfg.shutdown_timeout(), Duration::from_secs(8));
}

#[test]
fn test_system_config_accepts_global_alias() {
    let yaml = r#"
global:
  channel_size: 128
  shutdown_timeout: 3s
pipeline: {}
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert_eq!(config.system.channel_size(), 128);
    assert_eq!(config.system.shutdown_timeout(), Duration::from_secs(3));
}

#[test]
fn test_validate_rejects_zero_system_channel_size() {
    let yaml = r#"
system:
  channel_size: 0
pipeline: {}
"#;
    assert_invalid_config(yaml, "system.channel_size");
}

#[test]
fn test_validate_rejects_zero_transform_channel_size() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
  transforms:
    - id: t1
      to: [sink1]
      channel_size: 0
  sinks:
    - id: sink1
      type: console
"#;
    assert_invalid_config(yaml, "Transform 't1'");
}

#[test]
fn test_validate_rejects_zero_sink_channel_size() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
  sinks:
    - id: sink1
      type: console
      channel_size: 0
"#;
    assert_invalid_config(yaml, "Sink 'sink1'");
}

#[test]
fn test_validate_rejects_zero_internal_channel_size() {
    let yaml = r#"
pipeline:
  internal:
    metric:
      channel_size: 0
"#;
    assert_invalid_config(yaml, "Internal channel 'internal::metric'");
}

#[test]
fn test_system_notify_silence_merge_overrides() {
    let base = Config::from_yaml(
        r#"
system:
  notify:
    silence:
      window: 2h
      key: "{{ $.name }}"
pipeline: {}
"#,
    )
    .unwrap();

    let other = Config::from_yaml(
        r#"
system:
  notify:
    silence:
      key: "{{ $.message }}"
pipeline: {}
"#,
    )
    .unwrap();

    let mut merged = base;
    merged.merge(other);

    let silence = merged.system.notify.silence.as_ref().unwrap();
    assert_eq!(silence.window, Some(Duration::from_secs(7200)));
    assert_eq!(silence.key.as_deref(), Some("{{ $.message }}"));
}

#[test]
fn test_validate_rejects_system_notify_active_window_missing_end() {
    let yaml = r#"
system:
  notify:
    active_window:
      start: "08:00"
pipeline: {}
"#;
    assert_invalid_config(yaml, "system.notify.active_window.end");
}

#[test]
fn test_validate_rejects_system_notify_active_window_invalid_timezone() {
    let yaml = r#"
system:
  notify:
    active_window:
      start: "08:00"
      end: "22:00"
      timezone: "Not/AZone"
pipeline: {}
"#;
    assert_invalid_config(yaml, "system.notify.active_window.timezone");
}

#[test]
fn test_system_api_enabled_default_false_when_omitted() {
    let yaml = r#"
system:
  api:
    port: 9001
pipeline: {}
"#;

    let mut config = Config::from_yaml(yaml).expect("Failed to parse YAML");

    // Omitted field remains None right after deserialization.
    assert_eq!(config.system.api.enabled, None);
    // Effective behavior is still false even before normalize.
    assert!(!config.system.api.enabled());

    // Normalize makes intent explicit for deterministic serialization.
    config.normalize().expect("Normalize should succeed");
    assert_eq!(config.system.api.enabled, Some(false));
    assert!(!config.system.api.enabled());
    assert_eq!(config.system.api.port(), 9001);

    let rendered = serde_yaml::to_string(&config).expect("Serialize config");
    assert!(
        rendered.contains("enabled: false"),
        "Rendered YAML should include explicit enabled=false after normalize, got:\n{}",
        rendered
    );
}

#[test]
fn test_system_api_enabled_true_preserved() {
    let yaml = r#"
system:
  api:
    enabled: true
pipeline: {}
"#;

    let mut config = Config::from_yaml(yaml).expect("Failed to parse YAML");
    assert_eq!(config.system.api.enabled, Some(true));

    config.normalize().expect("Normalize should succeed");
    assert_eq!(config.system.api.enabled, Some(true));
    assert!(config.system.api.enabled());
}

#[test]
fn test_from_dir_merge() {
    let dir = tempdir().unwrap();
    let path = dir.path();

    // 1. sources.yaml
    let sources_yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
"#;
    let mut f = File::create(path.join("01_sources.yaml")).unwrap();
    f.write_all(sources_yaml.as_bytes()).unwrap();

    // 2. sinks.yaml
    let sinks_yaml = r#"
pipeline:
  sinks:
    - id: sink1
      type: console
"#;
    let mut f = File::create(path.join("02_sinks.yaml")).unwrap();
    f.write_all(sinks_yaml.as_bytes()).unwrap();

    let config = Config::from_file(path).unwrap();
    assert_eq!(config.pipeline.sources.len(), 1);
    assert_eq!(config.pipeline.sources[0].id, "src1");
    assert_eq!(config.pipeline.sinks.len(), 1);
    assert_eq!(config.pipeline.sinks[0].id, "sink1");
}

#[test]
fn test_from_dir_empty_fail() {
    let dir = tempdir().unwrap();
    let path = dir.path();

    let result = Config::from_file(path);
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("No .yaml or .yml files")
    );
}

#[test]
fn test_env_var_substitution() {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
      config:
        path: "${HOME}"
  sinks:
    - id: sink1
      type: console
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let path = config.pipeline.sources[0]
        .config
        .get("path")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(path, home);
}

#[test]
fn test_env_var_missing_error() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
      config:
        url: "${NONEXISTENT_PIPEFLOW_VAR}"
  sinks:
    - id: sink1
      type: console
"#;
    let err = Config::from_yaml(yaml).unwrap_err();
    assert!(err.to_string().contains("environment variable"));
}

#[test]
fn test_env_var_preserves_dollar_var_syntax() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
      config:
        id_field: "$UUID"
        time_field: "$NOW"
  sinks:
    - id: sink1
      type: console
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let id_field = config.pipeline.sources[0]
        .config
        .get("id_field")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(id_field, "$UUID");
    let time_field = config.pipeline.sources[0]
        .config
        .get("time_field")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(time_field, "$NOW");
}

#[test]
fn test_env_var_ignores_invalid_syntax() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [sink1]
      config:
        expr1: "${ $.price }"
        expr2: "${invalid-var-name}"
  sinks:
    - id: sink1
      type: console
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let expr1 = config.pipeline.sources[0]
        .config
        .get("expr1")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(expr1, "${ $.price }");

    let expr2 = config.pipeline.sources[0]
        .config
        .get("expr2")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(expr2, "${invalid-var-name}");
}
