//! The names of the deployments of `tests/`. A deployment drops each database whose name starts
//! with its prefix, its tenants' databases, so no name of a deployment may start another.

use std::fs;

#[test]
fn no_name_of_a_deployment_starts_another() {
    let tests = concat!(env!("CARGO_MANIFEST_DIR"), "/tests");
    let mut names = Vec::new();
    for entry in fs::read_dir(tests).expect("tests/ is readable") {
        let path = entry.expect("tests/ is readable").path();
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        let text = fs::read_to_string(&path).expect("a test file is readable");
        for call in text.split("Deployment::new(\"").skip(1) {
            let name = call.split('"').next().expect("a name");
            names.push(name.to_owned());
        }
    }
    assert!(
        !names.is_empty(),
        "No test file calls `Deployment::new(\"..\", mode)`. If the tests build their deployments \
         another way, change this test to read their names"
    );
    for name in &names {
        for other in &names {
            assert!(
                name == other || !other.starts_with(&format!("{name}_")),
                "The deployment `{other}` starts with `{name}_`, so the prefix of `{name}` names \
                 the databases of `{other}`, and each test drops the other's. Rename one of them"
            );
        }
        assert_eq!(
            names.iter().filter(|other| *other == name).count(),
            1,
            "Two tests have the deployment `{name}`, so each drops the other's databases. Give \
             each test a name of its own"
        );
    }
}
