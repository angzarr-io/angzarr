use super::*;

#[test]
fn internal_means_a_workspace_crate() {
    let mut m = Model::default();
    m.workspace_crates.insert("router".into());
    assert!(m.is_internal("router"));
    assert!(m.is_internal("router::saga"));
    assert!(!m.is_internal("prost::Message"));
    assert!(!m.is_internal("router_ffi"));
}
