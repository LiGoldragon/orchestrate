use logos_zero::{Actualizing, File, Generating, Potential};
fn main() {
    let root = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("manifest"));
    for (source, committed) in [("public-call", "public_call"), ("meta-call", "meta_call")] {
        let text = std::fs::read_to_string(root.join(format!("logos/{source}.logos")))
            .expect("authored call contract");
        let generated = Potential::<File>::from(text)
            .actualize()
            .expect("checked Logos")
            .generate()
            .expect("generated call contract");
        assert!(generated.omitted.is_empty(), "omitted contract imports");
        assert_eq!(
            generated.rust,
            std::fs::read_to_string(root.join(format!("src/generated/{committed}.rs")))
                .expect("committed generation")
        );
    }
}
