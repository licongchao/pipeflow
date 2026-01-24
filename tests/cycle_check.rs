use pipeflow::config::Config;
use pipeflow::engine::Engine;

#[tokio::test]
async fn test_cycle_detection() {
    let yaml = r#"
pipeline:
  sources:
    - id: source1
      type: http_client
      to: [transform1]
      config:
        urls:
          - name: "default"
            url: "http://localhost:8080"
        interval: "1m"

  transforms:
    - id: transform1
      to: ["transform2"] # Cycle!

    - id: transform2
      to: ["transform1"]
"#;

    let config: Config = serde_yaml::from_str(yaml).expect("Failed to parse YAML");
    let result = Engine::from_config(config);

    let err = match result {
        Ok(_) => panic!("Expected cycle detection error"),
        Err(err) => err,
    };
    assert!(err.to_string().to_lowercase().contains("cycle detected"));
}
