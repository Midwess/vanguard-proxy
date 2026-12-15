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

/// The smallest configuration each plugin accepts.
fn minimal(name: PluginName) -> serde_json::Value {
    match name {
        PluginName::IpRestriction => json!({"deny": []}),
        PluginName::RateLimiting => json!({"minute": 1}),
        _ => json!({}),
    }
}

#[test]
fn resolves_built_in_names() {
    for name in PluginName::ALL {
        assert_eq!(name.as_str().parse::<PluginName>(), Ok(*name));
        assert_eq!(
            validate(name.as_str(), &minimal(*name)).map(|c| c.name()),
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

mod cors {
    use super::*;

    #[test]
    fn fills_kong_defaults() {
        let config = validate("cors", &json!({})).unwrap();
        assert_eq!(
            config.to_json(),
            json!({
                "origins": null, "headers": null, "exposed_headers": null,
                "methods": ["GET", "HEAD", "PUT", "PATCH", "POST", "DELETE", "OPTIONS", "TRACE", "CONNECT"],
                "max_age": null, "credentials": false, "private_network": false,
                "preflight_continue": false
            })
        );
    }

    #[test]
    fn accepts_star_literals_and_regexes() {
        let config = json!({
            "origins": ["*", "https://bar.test:1234", "(.*[./])?foo\\.test", "^http://x\\.test$"],
            "headers": ["x-one", "x-two"],
            "max_age": 3600,
            "credentials": true
        });
        assert!(validate("cors", &config).is_ok());
    }

    #[test]
    fn rejects_invalid_patterns_methods_and_values() {
        for config in [
            json!({"origins": ["(unclosed"]}),
            json!({"origins": ["(?=lookahead)x"]}),
            json!({"methods": ["GET", "BREW"]}),
            json!({"headers": ["bad\nvalue"]}),
            json!({"max_age": -1}),
            json!({"origin": ["*"]}),
        ] {
            assert!(
                matches!(
                    validate("cors", &config),
                    Err(ConfigError::Invalid {
                        plugin: PluginName::Cors,
                        ..
                    })
                ),
                "{config} was accepted"
            );
        }
    }
}

mod ip_restriction {
    use super::*;

    #[test]
    fn needs_allow_or_deny_and_valid_entries() {
        assert!(
            validate(
                "ip-restriction",
                &json!({"deny": ["127.0.0.1", "10.0.0.0/8", "::1/128"]})
            )
            .is_ok()
        );
        assert!(validate("ip-restriction", &json!({"allow": []})).is_ok());
        for config in [
            json!({}),
            json!({"status": 401}),
            json!({"deny": ["not-an-ip"]}),
            json!({"allow": ["10.0.0.0/33"]}),
            json!({"deny": ["127.0.0.1"], "status": 99}),
        ] {
            assert!(
                validate("ip-restriction", &config).is_err(),
                "{config} was accepted"
            );
        }
    }
}

mod rate_limiting {
    use super::*;

    #[test]
    fn fills_kong_defaults() {
        let config = validate("rate-limiting", &json!({"minute": 6})).unwrap();
        assert_eq!(
            config.to_json(),
            json!({
                "second": null, "minute": 6, "hour": null, "day": null, "month": null, "year": null,
                "limit_by": "consumer", "header_name": null, "path": null, "policy": "local",
                "fault_tolerant": true, "hide_client_headers": false, "error_code": 429,
                "error_message": "API rate limit exceeded", "sync_rate": -1.0
            })
        );
    }

    #[test]
    fn rejects_kongs_invalid_combinations_and_unsupported_policies() {
        for config in [
            json!({}),
            json!({"second": 0}),
            json!({"second": 10, "minute": 5}),
            json!({"minute": 5, "limit_by": "header"}),
            json!({"minute": 5, "limit_by": "path"}),
            json!({"minute": 5, "policy": "redis"}),
            json!({"minute": 5, "policy": "cluster"}),
            json!({"minute": 5, "sync_rate": 10}),
            json!({"minute": 5, "redis": {"host": "localhost"}}),
            json!({"minute": 1.5}),
        ] {
            assert!(
                validate("rate-limiting", &config).is_err(),
                "{config} was accepted"
            );
        }
        assert!(
            validate(
                "rate-limiting",
                &json!({"minute": 5, "limit_by": "header", "header_name": "x-key"})
            )
            .is_ok()
        );
    }
}

mod request_transformer {
    use super::*;

    #[test]
    fn fills_kong_defaults() {
        let config = validate("request-transformer", &json!({})).unwrap();
        let empty = json!({"body": [], "headers": [], "querystring": []});
        assert_eq!(
            config.to_json(),
            json!({
                "http_method": null, "remove": empty, "rename": empty,
                "replace": {"body": [], "headers": [], "querystring": [], "uri": null},
                "add": empty, "append": empty
            })
        );
    }

    #[test]
    fn rejects_body_operations_templates_and_malformed_entries() {
        for config in [
            json!({"add": {"body": ["a:b"]}}),
            json!({"remove": {"body": ["a"]}}),
            json!({"add": {"headers": ["x-a:$(headers.host)"]}}),
            json!({"add": {"headers": ["x-a"]}}),
            json!({"add": {"headers": ["x-a:"]}}),
            json!({"rename": {"headers": ["x-a"]}}),
            json!({"add": {"querystring": ["q"]}}),
            json!({"replace": {"uri": "no-slash"}}),
            json!({"http_method": "get"}),
            json!({"replace": {"headers": ["host:not a host"]}}),
        ] {
            assert!(
                validate("request-transformer", &config).is_err(),
                "{config} was accepted"
            );
        }
        assert!(validate(
            "request-transformer",
            &json!({"add": {"headers": ["x-a:1"], "querystring": ["q:2"]}, "rename": {"headers": ["x-old:x-new"]}})
        )
        .is_ok());
    }
}

mod response_transformer {
    use super::*;

    #[test]
    fn fills_kong_defaults() {
        let config = validate("response-transformer", &json!({})).unwrap();
        let plain = json!({"json": [], "headers": []});
        let typed = json!({"json": [], "json_types": [], "headers": []});
        assert_eq!(
            config.to_json(),
            json!({"remove": plain, "rename": plain, "replace": typed, "add": typed, "append": typed})
        );
    }

    #[test]
    fn rejects_body_operations_framing_headers_and_malformed_entries() {
        for config in [
            json!({"add": {"json": ["p1:v1"]}}),
            json!({"append": {"json_types": ["string"]}}),
            json!({"remove": {"json": ["p1"]}}),
            json!({"add": {"headers": ["content-length:10"]}}),
            json!({"replace": {"headers": ["Transfer-Encoding:chunked"]}}),
            json!({"rename": {"headers": ["x-a:connection"]}}),
            json!({"add": {"headers": ["x-a"]}}),
            json!({"rename": {"headers": ["x-a"]}}),
        ] {
            assert!(
                validate("response-transformer", &config).is_err(),
                "{config} was accepted"
            );
        }
        // Kong ignores a value after a removed header's name.
        assert!(validate(
            "response-transformer",
            &json!({"remove": {"headers": ["h1:v1", "content-length"]}, "append": {"headers": ["h3:v4"]}})
        )
        .is_ok());
    }
}
