//! Run-level pairing of files from a local MC production.

use std::{fs, io};

use gluex_rs::{
    RunPeriod,
    datasets::{DatasetPathError, Production},
};

#[test]
fn linked_mc_uses_run_numbers_and_ignores_unrelated_files() {
    let root = tempfile::tempdir().unwrap();
    let mc = Production::new(root.path().to_owned(), RunPeriod::RP2017_01, 2);
    let directory = root.path().join("RunPeriod-2017-01/flat_MC/ver02");
    let accepted = directory.join("trees/tree_ksks__B4_M16_phasespace");
    let thrown = directory.join("thrown");
    fs::create_dir_all(&accepted).unwrap();
    fs::create_dir(&thrown).unwrap();

    let pairs = |runs: Option<&[i64]>| mc.linked_mc("tree_ksks__B4_M16", "phasespace", runs);
    let a = accepted.join("tree_ksks__B4_M16_phasespace_031057.root");
    let t = thrown.join("tree_thrown_phasespace_031057.root");
    for path in [
        a.clone(),
        t.clone(),
        thrown.join("tree_thrown_other_031058.root"),
        thrown.join("tree_thrown_phasespace_031059_001.root"),
        accepted.join("tree_ksks__B4_M16_phasespace_31060.root"),
    ] {
        fs::write(path, []).unwrap();
    }
    let expected = vec![(a, t)];
    assert_eq!(pairs(None).unwrap(), expected);

    fs::write(thrown.join("tree_thrown_phasespace_031058.root"), []).unwrap();
    let error = pairs(None).unwrap_err();
    assert!(matches!(
        error,
        DatasetPathError::Access { ref source, .. } if source.kind() == io::ErrorKind::NotFound
    ));
    assert!(error.to_string().contains("Missing accepted runs [31058]"));
    assert_eq!(pairs(Some(&[31057, 31057])).unwrap(), expected);
}
