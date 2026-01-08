use super::*;

#[test]
fn test_from_yaml_valid() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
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
    - id: dup
      type: http_client
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Duplicate source ID"));
}

#[test]
fn test_validate_duplicate_transform_id() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: dup
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.a"
                to: "$.a"
    - id: dup
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.b"
                to: "$.b"
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Duplicate transform ID"));
}

#[test]
fn test_validate_duplicate_sink_id() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: dup
      type: console
      inputs: [src1]
    - id: dup
      type: console
      inputs: [src1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Duplicate sink ID"));
}

#[test]
fn test_validate_unknown_input_transform() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [unknown_node]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("unknown input"));
}

#[test]
fn test_validate_unknown_input_sink() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: s1
      type: console
      inputs: [nonexistent]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("unknown input"));
}

#[test]
fn test_validate_transform_input_must_be_emitter() {
    // Transforms can only subscribe to emitters (sources/transforms), not sinks.
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [sink1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("non-emitting input"));
}

#[test]
fn test_validate_transform_requires_inputs() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("has no inputs defined"));
}

#[test]
fn test_validate_sink_requires_inputs() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: sink1
      type: console
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("has no inputs defined"));
}

#[test]
fn test_validate_no_cycles() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
    - id: t2
      inputs: [t1]
      steps:
        - type: filter
          config:
            field: "$.x"
            operator: eq
            value: 1
  sinks:
    - id: sink1
      type: console
      inputs: [t2]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn test_validate_cycle_detection() {
    // Create a cycle: t1 -> t2 -> t1
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1, t2]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
    - id: t2
      inputs: [t1]
      steps:
        - type: filter
          config:
            field: "$.x"
            operator: eq
            value: 1
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Cycle detected"));
}

#[test]
fn test_global_config_default() {
    let cfg = GlobalConfig::default();
    assert_eq!(cfg.output_buffer_size(), 1024);
}

#[test]
fn test_validate_internal_source_valid() {
    let yaml = r#"
pipeline:
  sources:
    - id: internal::dlq
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [internal::dlq]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn test_validate_internal_source_invalid() {
    let yaml = r#"
pipeline:
  sources:
    - id: invalid_internal
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [invalid_internal]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string()
            .contains("Internal source must have a built-in id")
    );
}

#[test]
fn test_validate_internal_sink_requires_target_internal_source() {
    // Internal sink targets internal::event, but internal::event source is not configured.
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
  sinks:
    - id: send_to_event
      type: internal
      inputs: [src1]
      config:
        target: "internal::event"
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("not configured"));
    assert!(err.to_string().contains("internal::event"));
}

#[test]
fn test_validate_internal_sink_invalid_target() {
    // Internal sink target must be a valid internal ID.
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
    - id: internal::event
      type: internal
  sinks:
    - id: send_to_invalid
      type: internal
      inputs: [src1]
      config:
        target: "internal::unknown"
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("invalid target"));
}

#[test]
fn test_validate_internal_sink_ok_when_target_internal_source_configured() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
    - id: internal::event
      type: internal
  sinks:
    - id: send_to_event
      type: internal
      inputs: [src1]
      config:
        target: "internal::event"
    - id: event_console
      type: console
      inputs: [internal::event]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn test_global_config_serde() {
    let yaml = r#"
output_buffer_size: 2048
"#;
    let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.output_buffer_size(), 2048);
}

#[test]
fn test_global_config_serde_accepts_only_current_key() {
    let yaml = r#"
output_buffer_size: 2048
"#;
    let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.output_buffer_size(), 2048);
}

#[test]
fn test_source_config_output_buffer_size() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      output_buffer_size: 256
"#;
    let config = Config::from_yaml(yaml).unwrap();
    assert_eq!(config.pipeline.sources[0].output_buffer_size, Some(256));
}

#[test]
fn test_validate_transform_requires_steps() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1]
  sinks:
    - id: sink1
      type: console
      inputs: [t1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("has no steps"));
}

#[test]
fn test_from_dir_merge() {
    use std::fs::File;
    use std::io::Write;
    use tempfile::tempdir;

    let dir = tempdir().unwrap();
    let path = dir.path();

    // 1. sources.yaml
    let sources_yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
"#;
    let mut f = File::create(path.join("01_sources.yaml")).unwrap();
    f.write_all(sources_yaml.as_bytes()).unwrap();

    // 2. sinks.yaml
    let sinks_yaml = r#"
pipeline:
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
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
    use tempfile::tempdir;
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
fn test_validate_unused_source() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
    - id: unused
      type: http_client
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Source 'unused' is not used"));
}

#[test]
fn test_validate_unused_transform() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings: []
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("Transform 't1' is not used"));
}

#[test]
fn test_auto_internal_source() {
    // internal::event is referenced but not in sources
    let yaml = r#"
pipeline:
  sinks:
    - id: sink1
      type: console
      inputs: [internal::event]
"#;
    // manually call normalize to simulate from_file behavior or just test normalize
    let mut config = Config::from_yaml(yaml).unwrap();
    config.normalize().unwrap();
    config.validate().unwrap();

    assert_eq!(config.pipeline.sources.len(), 1);
    assert_eq!(config.pipeline.sources[0].id, "internal::event");
}

#[test]
fn test_internal_sink_default_console() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: implicit_console
      type: internal
      inputs: [src1]
      # No config -> should default to console json
"#;
    let mut config = Config::from_yaml(yaml).unwrap();
    config.normalize().unwrap();
    config.validate().unwrap();

    let sink = &config.pipeline.sinks[0];
    assert_eq!(sink.sink_type, "console");
    let json_str = serde_json::to_string(&sink.config).unwrap();
    assert!(
        json_str.contains(r#""format":"json""#),
        "Expected format: json, got: {json_str}"
    );
}

#[test]
fn test_normalize_outputs_to_inputs() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      outputs: [t1]
  transforms:
    - id: t1
      steps: []
      outputs: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    let mut config = Config::from_yaml(yaml).unwrap();
    config.normalize().unwrap();
    // Just check resolution, skipping full validation which might complain about steps/inputs

    let t1 = config
        .pipeline
        .transforms
        .iter()
        .find(|t| t.id == "t1")
        .unwrap();
    assert_eq!(t1.inputs, vec!["src1"]);

    let sink1 = config
        .pipeline
        .sinks
        .iter()
        .find(|s| s.id == "sink1")
        .unwrap();
    assert_eq!(sink1.inputs, vec!["t1"]);
}

#[test]
fn test_normalize_mixed_inputs_outputs() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      outputs: [t1]
    - id: src2
      type: http_client
  transforms:
    - id: t1
      inputs: [src2]
      steps: []
      outputs: [sink1]
  sinks:
    - id: sink1
      type: console
"#;
    let mut config = Config::from_yaml(yaml).unwrap();
    config.normalize().unwrap();

    let t1 = config
        .pipeline
        .transforms
        .iter()
        .find(|t| t.id == "t1")
        .unwrap();
    // Should have src1 (from output) and src2 (from input)
    // sorted order depends on implementation, but vector should contain both
    assert!(t1.inputs.contains(&"src1".to_string()));
    assert!(t1.inputs.contains(&"src2".to_string()));
    assert_eq!(t1.inputs.len(), 2);
}

#[test]
fn test_normalize_outputs_unknown_target() {
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      outputs: [non_existent]
"#;
    let mut config = Config::from_yaml(yaml).unwrap();
    let err = config.normalize().unwrap_err();
    assert!(err.to_string().contains("unknown targets"));
    assert!(err.to_string().contains("non_existent"));
}

#[test]
fn test_normalize_auto_internal_source_invalid_id_fails() {
    // internal::unknown is referenced but is not a supported internal source ID.
    let yaml = r#"
pipeline:
  sinks:
    - id: sink1
      type: console
      inputs: [internal::unknown]
"#;
    let mut config = Config::from_yaml(yaml).unwrap();
    let err = config.normalize().unwrap_err();
    assert!(err.to_string().contains("Auto-creation failed"));
    assert!(err.to_string().contains("internal::unknown"));
    assert!(err.to_string().contains("Valid IDs"));
}

#[test]
fn test_validate_internal_sink_target_wrong_type() {
    // internal sink config must have a string `target`.
    let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
    - id: internal::event
      type: internal
  sinks:
    - id: send_to_event
      type: internal
      inputs: [src1]
      config:
        target: 123
    - id: event_console
      type: console
      inputs: [internal::event]
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string()
            .contains("Internal sink 'send_to_event' has invalid config")
    );
}
