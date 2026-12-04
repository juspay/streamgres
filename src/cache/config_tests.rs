use super::*;

/// A read's own ttl wins; without one, the default.
#[test]
fn ttl_precedence() {
    let config = CacheConfig::default();
    assert_eq!(config.ttl_for(Some(Ttl::Immediate)), Ttl::Immediate);
    assert_eq!(config.ttl_for(None), config.default_ttl);
    assert!(Ttl::Immediate < Ttl::After(Duration::from_secs(1)));
    assert!(Ttl::After(Duration::from_secs(1)) < Ttl::Forever);
}
