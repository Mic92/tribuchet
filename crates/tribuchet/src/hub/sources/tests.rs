//! The lookup against a store of maps, shaped as a build that reads one
//! program file of many: the file a fixed output, the reader and stdenv
//! input-addressed, two input sources.

use std::collections::HashMap;
use std::future;

use super::*;

const H: &str = "00000000000000000000000000000000";

fn p(name: &str) -> String {
    format!("/nix/store/{H}-{name}")
}

/// A store's answers: derivers by output, references and whether
/// content-addressed by path (a valid path), outputs by derivation.
#[derive(Default)]
struct Maps {
    derivers: HashMap<String, Vec<String>>,
    infos: HashMap<String, (Vec<String>, bool)>,
    outputs: HashMap<String, Vec<String>>,
}

impl Store for Maps {
    fn derivers(&mut self, path: &str) -> impl Future<Output = Option<Vec<String>>> {
        future::ready(self.derivers.get(path).cloned())
    }
    fn info(&mut self, path: &str) -> impl Future<Output = Option<(Vec<String>, bool)>> {
        future::ready(self.infos.get(path).cloned())
    }
    fn outputs(&mut self, drv: &str) -> impl Future<Output = Option<Vec<String>>> {
        future::ready(self.outputs.get(drv).cloned())
    }
}

/// A build that reads program `file` with `reader`: its derivation
/// references two sources, bash (as `builtins.storePath` gives it), and
/// the derivations of the file (a fixed output), of stdenv and of the
/// reader, which also has a `doc` output the build does not consume and
/// the store does not have.
fn reading(file: &str, reader: &str) -> (Maps, BuildRequest) {
    let drv = p(&format!("{file}-{reader}-report.drv"));
    let out = p(&format!("{file}-{reader}-report"));
    let mut m = Maps::default();
    m.derivers.insert(out.clone(), vec![drv.clone()]);
    let refs = [
        p("source-stdenv.sh"),
        p("default-builder.sh"),
        p("bash"),
        p(&format!("{file}.drv")),
        p("stdenv.drv"),
        p(&format!("{reader}.drv")),
    ];
    m.infos.insert(drv, (refs.to_vec(), false));
    for (src, ca) in [
        ("source-stdenv.sh", true),
        ("default-builder.sh", true),
        ("bash", false),
    ] {
        m.infos.insert(p(src), (vec![], ca));
    }
    for (d, outs, ca) in [
        (format!("{file}.drv"), vec![p(file)], true),
        ("stdenv.drv".to_owned(), vec![p("stdenv")], false),
        (
            format!("{reader}.drv"),
            vec![p(reader), p(&format!("{reader}-doc"))],
            false,
        ),
    ] {
        m.infos.insert(outs[0].clone(), (vec![], ca));
        m.outputs.insert(p(&d), outs);
    }
    let req = BuildRequest {
        outputs: [("out".to_owned(), out)].into(),
        input_paths: [
            p("source-stdenv.sh"),
            p("default-builder.sh"),
            p("bash"),
            p(file),
            p("stdenv"),
            p(reader),
        ]
        .into(),
        ..Default::default()
    };
    (m, req)
}

fn digest(paths: &[String]) -> String {
    let mut paths = paths.to_vec();
    paths.sort_unstable();
    hex::encode(Sha256::digest(paths.join("\n")))
}

fn run<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

/// The content-addressed sources and the fixed output it consumes, not
/// the input-addressed inputs, nor an output it does not consume.
#[test]
fn the_sources_are_the_content_addressed_direct_inputs() {
    let (mut m, req) = reading("file-a", "reader-1");
    let want = digest(&[p("source-stdenv.sh"), p("default-builder.sh"), p("file-a")]);
    assert_eq!(run(sources(&mut m, &req)), Some(want));
}

/// The same file read by another reader has the same sources; another
/// file, others.
#[test]
fn the_same_bytes_under_another_reader_are_the_same_sources() {
    let of = |file, reader| {
        let (mut m, req) = reading(file, reader);
        run(sources(&mut m, &req))
    };
    assert_eq!(of("file-a", "reader-1"), of("file-a", "reader-2"));
    assert_ne!(of("file-a", "reader-1"), of("file-b", "reader-1"));
}

/// No deriver of its output (one already valid gets a scratch path), and
/// no content-addressed input, are no sources; so is a store that does
/// not answer for an input it consumes.
#[test]
fn none_where_the_store_knows_none() {
    let (mut m, req) = reading("file-a", "reader-1");
    m.derivers.clear();
    assert_eq!(run(sources(&mut m, &req)), None, "no deriver");
    let (mut m, req) = reading("file-a", "reader-1");
    let drv = m.derivers.values().next().unwrap()[0].clone();
    m.infos.insert(drv, (vec![p("stdenv.drv")], false));
    let none = run(sources(&mut m, &req));
    assert_eq!(none, None, "nothing content-addressed");
    let (mut m, req) = reading("file-a", "reader-1");
    m.infos.remove(&p("file-a"));
    assert_eq!(run(sources(&mut m, &req)), None, "a consumed input unknown");
}
