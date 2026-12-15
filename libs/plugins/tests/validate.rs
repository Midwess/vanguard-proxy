use serde_json::json;
use vanguard_plugins::{ConfigError, PluginName, validate};

#[test]
fn rejects_an_unknown_plugin_name() {
    for name in ["grpc-web", "key-auth", "", "CORRELATION-ID"] {
        assert!(
            matches!(
                validate(name, &json!({})),
                Err(ConfigError::UnknownPlugin(_))
            ),
            "{name} was accepted"
        );
    }
}

#[test]
fn resolves_built_in_names() {
    for name in PluginName::ALL {
        assert_eq!(name.as_str().parse::<PluginName>(), Ok(*name));
        assert_eq!(
            validate(name.as_str(), &json!({})).map(|c| c.name()),
            Ok(*name)
        );
    }
}

mod correlation_id {
    use super::*;
    use vanguard_plugins::{
        PluginConfig,
        correlation_id::{Config, Generator},
    };

    #[test]
    fn fills_kong_defaults_and_normalizes_them() {
        for empty in [json!({}), json!(null)] {
            let config = validate("correlation-id", &empty).unwrap();
            assert_eq!(
                config,
                PluginConfig::CorrelationId(Config {
                    header_name: "Kong-Request-ID".into(),
                    generator: Generator::UuidCounter,
                    echo_downstream: false,
                })
            );
            assert_eq!(
                config.to_json(),
                json!({"header_name": "Kong-Request-ID", "generator": "uuid#counter", "echo_downstream": false})
            );
        }
    }

    #[test]
    fn accepts_explicit_settings() {
        let config = validate(
            "correlation-id",
            &json!({"header_name": "X-Request-Id", "generator": "uuid", "echo_downstream": true}),
        )
        .unwrap();
        assert_eq!(
            config.to_json(),
            json!({"header_name": "X-Request-Id", "generator": "uuid", "echo_downstream": true})
        );
    }

    #[test]
    fn rejects_a_null_generator_like_kong() {
        assert_invalid(json!({"generator": null}));
    }

    #[test]
    fn rejects_the_unsupported_tracker_generator() {
        assert_invalid(json!({"generator": "tracker"}));
    }

    #[test]
    fn rejects_unknown_fields_and_invalid_header_names() {
        assert_invalid(json!({"header": "X-Request-Id"}));
        assert_invalid(json!({"header_name": "bad header"}));
        assert_invalid(json!({"header_name": ""}));
        assert_invalid(json!({"echo_downstream": "yes"}));
        assert_invalid(json!(["not", "an", "object"]));
    }

    fn assert_invalid(config: serde_json::Value) {
        assert!(
            matches!(
                validate("correlation-id", &config),
                Err(ConfigError::Invalid {
                    plugin: PluginName::CorrelationId,
                    ..
                })
            ),
            "{config} was accepted"
        );
    }
}

mod request_size_limiting {
    use super::*;
    use vanguard_plugins::{
        PluginConfig,
        request_size_limiting::{Config, SizeUnit},
    };

    fn limit(config: serde_json::Value) -> u64 {
        match validate("request-size-limiting", &config).unwrap() {
            PluginConfig::RequestSizeLimiting(config) => config.allowed_bytes(),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn fills_kong_defaults_and_normalizes_them() {
        let config = validate("request-size-limiting", &json!({})).unwrap();
        assert_eq!(
            config,
            PluginConfig::RequestSizeLimiting(Config {
                allowed_payload_size: 128,
                size_unit: SizeUnit::Megabytes,
                require_content_length: false,
            })
        );
        assert_eq!(
            config.to_json(),
            json!({"allowed_payload_size": 128, "size_unit": "megabytes", "require_content_length": false})
        );
        assert_eq!(limit(json!({})), 128 * 1_048_576);
    }

    #[test]
    fn converts_each_size_unit_with_kongs_factors() {
        assert_eq!(
            limit(json!({"allowed_payload_size": 10, "size_unit": "bytes"})),
            10
        );
        assert_eq!(
            limit(json!({"allowed_payload_size": 10, "size_unit": "kilobytes"})),
            10_240
        );
        assert_eq!(
            limit(json!({"allowed_payload_size": 10, "size_unit": "megabytes"})),
            10_485_760
        );
        assert_eq!(limit(json!({"allowed_payload_size": 0})), 0);
    }

    #[test]
    fn rejects_negative_overflowing_and_unknown_settings() {
        for config in [
            json!({"allowed_payload_size": -1}),
            json!({"allowed_payload_size": 1.5}),
            json!({"allowed_payload_size": u64::MAX, "size_unit": "kilobytes"}),
            json!({"size_unit": "gigabytes"}),
            json!({"require_content_length": null}),
            json!({"limit": 1}),
        ] {
            assert!(
                matches!(
                    validate("request-size-limiting", &config),
                    Err(ConfigError::Invalid {
                        plugin: PluginName::RequestSizeLimiting,
                        ..
                    })
                ),
                "{config} was accepted"
            );
        }
    }
}

#[test]
fn rejects_configuration_that_is_not_an_object() {
    for config in [
        json!(["X-Request-Id", "uuid", true]),
        json!("defaults"),
        json!(1),
    ] {
        assert!(
            matches!(
                validate("correlation-id", &config),
                Err(ConfigError::Invalid { .. })
            ),
            "{config} was accepted"
        );
    }
}
