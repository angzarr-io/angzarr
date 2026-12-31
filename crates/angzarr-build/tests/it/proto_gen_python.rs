//! `proto_gen_python`: `buf generate` in the project, then every module it
//! wrote headed with the generated marker and its imports rerooted, the
//! project's relative within `_gen` (item S). A `buf` of the test's own,
//! first on the PATH, writes what buf would. Alone in its process
//! (`alone`), as it sets the PATH for the process.

use crate::alone::alone;
use angzarr_build::{BuildError, Includes, ProtoInput, Protoc, PythonApp, proto_gen_python};

use test_dir::TestDir;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), std::path::Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

fn app() -> PythonApp {
    PythonApp {
        aggregate: "player".to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    }
}

/// The player's message types generated into `root`, protoc's work done in
/// `scratch`.
fn generate(root: &std::path::Path, scratch: &std::path::Path) -> Result<(), BuildError> {
    let spec = angzarr_project::proto_dir().display().to_string();
    let protoc = Protoc {
        includes: Includes::vendored(&[], &spec),
        scratch,
        program: std::path::Path::new("protoc"),
    };
    let player = ["io/angzarr/examples/v1/player.proto"];
    proto_gen_python(&real_fs(), root, &player, &protoc, &app())
}

/// A `buf` in `bin` running `script`.
fn buf(bin: &std::path::Path, script: &str) {
    let path = bin.join("buf");
    crate::disk::write_executable(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
}

#[test]
fn proto_gen_python_heads_and_reroots_what_buf_writes_and_fails_as_buf_does() {
    alone(
        concat!(
            module_path!(),
            "::proto_gen_python_heads_and_reroots_what_buf_writes_and_fails_as_buf_does"
        ),
        || {
            let bin = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-buf-bin"));
            let path = std::env::var_os("PATH").unwrap_or_default();
            let path = std::env::join_paths(
                std::iter::once(bin.to_path_buf()).chain(std::env::split_paths(&path)),
            )
            .unwrap();
            // SAFETY: this process runs this test alone (`alone`); nothing else
            // reads the environment.
            unsafe { std::env::set_var("PATH", path) };

            let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-proto-gen"));
            let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-proto-gen-scratch"));
            // It notes its arguments, but the image's directory, and that the
            // image is there.
            buf(
                &bin,
                "test -s \"$2\" && echo \"$1 $(basename $2) $3 $4 $5 $6\" >buf.ran\n\
             d=src/angzarr_player/_gen/io/angzarr/examples/v1\nmkdir -p $d\n\
             printf 'from io.angzarr.examples.v1 import cards_pb2 as c\\nfrom io.angzarr.v1 import options_pb2 as o\\n' > $d/player_pb2.py\n\
             : > $d/cards_pb2.py\n\
             printf 'import beside_pb2 as b\\n' > src/angzarr_player/_gen/alone_pb2.py",
            );
            generate(&root, &scratch).unwrap();
            // Why: a module in no folder kept protoc's import of its neighbour, which is
            // installed nowhere.
            let alone =
                crate::disk::read_to_string(root.join("src/angzarr_player/_gen/alone_pb2.py"))
                    .unwrap();
            assert!(
                alone.ends_with("\nfrom . import beside_pb2 as b\n"),
                "{alone}"
            );
            let pb2 = crate::disk::read_to_string(
                root.join("src/angzarr_player/_gen/io/angzarr/examples/v1/player_pb2.py"),
            )
            .unwrap();
            let (header, rest) = pb2.split_once('\n').unwrap();
            assert!(angzarr_codegen::is_generated(header), "{pb2}");
            assert_eq!(
                rest,
                "from . import cards_pb2 as c\n\
             from angzarr_client.proto.io.angzarr.v1 import options_pb2 as o\n"
            );

            let ran = crate::disk::read_to_string(root.join("buf.ran")).unwrap();
            assert_eq!(
                ran,
                "generate protos.binpb --path io/angzarr/examples/v1/cards.proto \
                 --path io/angzarr/examples/v1/player.proto\n"
            );
            let left = crate::disk::entries(&scratch).unwrap();
            assert_eq!(
                left,
                Vec::<std::path::PathBuf>::new(),
                "its work is removed"
            );

            buf(&bin, "echo broken >&2\nexit 3");
            assert_eq!(
                generate(&root, &scratch),
                Err(BuildError::Buf {
                    ext_err_txt: "broken".to_string()
                })
            );

            // Without a buf, the user is told what to install, not that some
            // file was not found.
            let protoc_alone = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-no-buf"));
            let protoc = std::env::split_paths(&std::env::var_os("PATH").unwrap())
                .map(|dir| dir.join("protoc"))
                .find(|protoc| crate::disk::exists(protoc))
                .unwrap();
            std::os::unix::fs::symlink(protoc, protoc_alone.join("protoc")).unwrap();
            // SAFETY: as above.
            unsafe { std::env::set_var("PATH", protoc_alone.path()) };
            assert_eq!(
                generate(&root, &scratch),
                Err(BuildError::NotInstalled {
                    program: "buf".to_string()
                })
            );
        },
    );
}
