fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    assert!(
        std::env::var("PROFILE").as_deref() != Ok("release")
            || std::env::var_os("CARGO_FEATURE_TEST_FORWARD_AUTH").is_none(),
        "a release build cannot enable test-forward-auth"
    );
}
