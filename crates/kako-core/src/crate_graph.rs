//! Compile-graph invariants for the workspace split (ADR 0010).

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use serde::Deserialize;

    /// What one workspace crate may take as a normal dependency.
    struct Rule {
        name: &'static str,
        /// Workspace crates it may depend on directly. Every direct edge of
        /// every crate is checked, so a transitive path is allowed only when
        /// each of its steps is.
        workspace: &'static [&'static str],
        external: External,
    }

    /// Crates outside the workspace, by package name.
    enum External {
        Only(&'static [&'static str]),
        /// Refuses each named crate and its family: `arrow` also refuses
        /// `arrow-array`.
        Except(&'static [&'static str]),
    }

    /// The ADR 0010 layers, lowest first. Every workspace crate has one rule.
    const RULES: &[Rule] = &[
        Rule {
            name: "kako-core",
            workspace: &[],
            external: External::Only(&["libc", "serde", "serde_json", "sha2"]),
        },
        Rule {
            name: "kako-source-sekai",
            workspace: &["kako-core"],
            external: External::Except(&["duckdb", "mizuchi", "arrow", "kekkai"]),
        },
        Rule {
            name: "kako-sandbox",
            workspace: &["kako-core"],
            external: External::Except(&["duckdb", "mizuchi", "arrow"]),
        },
        Rule {
            name: "kako-engine-duckdb",
            workspace: &["kako-core"],
            external: External::Except(&[]),
        },
        Rule {
            name: "kako-engine-mizuchi",
            workspace: &["kako-core"],
            external: External::Except(&[]),
        },
        Rule {
            name: "kako-engine-python",
            workspace: &["kako-core"],
            external: External::Except(&[]),
        },
        Rule {
            name: "kako-worker",
            workspace: &[
                "kako-core",
                "kako-engine-duckdb",
                "kako-engine-mizuchi",
                "kako-engine-python",
            ],
            external: External::Except(&[]),
        },
        Rule {
            name: "kako",
            workspace: &[
                "kako-core",
                "kako-engine-python",
                "kako-sandbox",
                "kako-source-sekai",
                "kako-worker",
            ],
            external: External::Except(&[]),
        },
    ];

    /// The part of `cargo metadata` output the rules read.
    #[derive(Deserialize)]
    struct Graph {
        packages: Vec<Package>,
    }

    #[derive(Deserialize)]
    struct Package {
        name: String,
        manifest_path: PathBuf,
        dependencies: Vec<Dependency>,
    }

    #[derive(Deserialize)]
    struct Dependency {
        /// The package name, also when the manifest renames the dependency.
        name: String,
        /// `None` for a normal dependency, else `dev` or `build`.
        kind: Option<String>,
    }

    impl Graph {
        /// Reads the workspace members and their declared dependencies.
        /// `--no-deps` needs neither network nor a filled cargo cache, and it
        /// lists optional and platform-specific dependencies too.
        fn read(manifest: &Path) -> Self {
            let output = Command::new(env!("CARGO"))
                .args(["metadata", "--no-deps", "--locked", "--offline"])
                .args(["--format-version", "1", "--manifest-path"])
                .arg(manifest)
                .output()
                .expect("run cargo metadata");
            assert!(
                output.status.success(),
                "cargo metadata failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            Self::parse(&output.stdout)
        }

        fn parse(json: &[u8]) -> Self {
            serde_json::from_slice(json).expect("parse cargo metadata")
        }

        fn workspace() -> Self {
            Self::read(&workspace_root().join("Cargo.toml"))
        }

        fn package(&mut self, name: &str) -> &mut Package {
            self.packages.iter_mut().find(|p| p.name == name).unwrap()
        }

        /// Every way the graph breaks `RULES`, one message each.
        fn violations(&self) -> Vec<String> {
            let is_member = |name: &str| self.packages.iter().any(|p| p.name == name);
            let mut found: Vec<String> = RULES
                .iter()
                .filter(|rule| !is_member(rule.name))
                .map(|rule| format!("{} has a rule but is not in the workspace", rule.name))
                .collect();
            for package in &self.packages {
                let Some(rule) = RULES.iter().find(|rule| rule.name == package.name) else {
                    found.push(format!("{} has no rule in {}", package.name, file!()));
                    continue;
                };
                for dep in package.dependencies.iter().filter(|d| d.kind.is_none()) {
                    let name = dep.name.as_str();
                    let allowed = if is_member(name) {
                        rule.workspace.contains(&name)
                    } else {
                        match rule.external {
                            External::Only(names) => names.contains(&name),
                            External::Except(names) => !names.iter().any(|banned| {
                                name.strip_prefix(banned)
                                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('-'))
                            }),
                        }
                    };
                    if !allowed {
                        found.push(format!(
                            "{} -> {name} is not allowed: remove it from {}, or change the rule in {}",
                            package.name,
                            package.manifest_path.display(),
                            file!()
                        ));
                    }
                }
            }
            found
        }
    }

    fn workspace_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    fn crate_toml(name: &str) -> String {
        fs::read_to_string(
            workspace_root()
                .join("crates")
                .join(name)
                .join("Cargo.toml"),
        )
        .unwrap()
    }

    #[test]
    fn workspace_follows_the_crate_layers() {
        let found = Graph::workspace().violations();
        assert!(found.is_empty(), "{}", found.join("\n"));
    }

    #[test]
    fn forbidden_edges_name_the_path_and_manifest() {
        for (from, to) in [
            ("kako-core", "kako-sandbox"),
            ("kako-core", "tokio"),
            ("kako-source-sekai", "kako-worker"),
            ("kako-source-sekai", "duckdb"),
            ("kako-source-sekai", "mizuchi"),
            ("kako-source-sekai", "arrow"),
            ("kako-source-sekai", "kekkai"),
            ("kako-source-sekai", "duckdb-loadable-macros"),
            ("kako-source-sekai", "mizuchi-io"),
            ("kako-source-sekai", "arrow-array"),
            ("kako-source-sekai", "kekkai-guest"),
            ("kako-sandbox", "kako-worker"),
            ("kako-sandbox", "duckdb"),
            ("kako-sandbox", "mizuchi"),
            ("kako-sandbox", "arrow"),
            ("kako-engine-duckdb", "kako-worker"),
            ("kako-engine-mizuchi", "kako-worker"),
            ("kako-engine-python", "kako-worker"),
            ("kako-worker", "kako"),
            ("kako", "kako-engine-duckdb"),
        ] {
            let mut graph = Graph::workspace();
            graph.package(from).dependencies.push(Dependency {
                name: to.to_owned(),
                kind: None,
            });
            let edge = format!("{from} -> {to} ");
            let manifest = format!("crates/{from}/Cargo.toml");
            let found = graph.violations();
            assert!(
                found
                    .iter()
                    .any(|message| message.contains(&edge) && message.contains(&manifest)),
                "{edge}must be reported with {manifest}: {found:?}"
            );
        }
    }

    #[test]
    fn every_crate_needs_a_rule_and_every_rule_a_crate() {
        let mut graph = Graph::workspace();
        graph.package("kako-worker").name = "kako-new".to_owned();
        let found = graph.violations().join("\n");
        assert!(found.contains("kako-new has no rule"), "{found}");
        assert!(found.contains("kako-worker has a rule but"), "{found}");
    }

    #[test]
    #[should_panic(expected = "cargo metadata failed")]
    fn a_failing_cargo_call_fails_the_check() {
        Graph::read(&workspace_root().join("no-such-dir/Cargo.toml"));
    }

    #[test]
    #[should_panic(expected = "parse cargo metadata")]
    fn unreadable_metadata_fails_the_check() {
        Graph::parse(b"{}");
    }

    #[test]
    fn kako_depends_on_envelope_keys_not_sekai_keys() {
        let kako = crate_toml("kako");
        assert!(
            kako.contains("envelope-keys") && !kako.contains("sekai-keys"),
            "kako must depend on envelope-keys, not sekai-keys:\n{kako}"
        );
        let workspace = fs::read_to_string(workspace_root().join("Cargo.toml")).unwrap();
        assert!(
            workspace.contains("envelope-keys") && !workspace.contains("sekai-keys"),
            "workspace must depend on envelope-keys, not sekai-keys:\n{workspace}"
        );
        let lock = fs::read_to_string(workspace_root().join("Cargo.lock")).unwrap();
        let kako_pkg = lock
            .split("[[package]]")
            .find(|pkg| {
                pkg.trim_start().starts_with("name = \"kako\"") && !pkg.contains("source =")
            })
            .expect("kako package in Cargo.lock");
        assert!(
            kako_pkg.contains("envelope-keys") && !kako_pkg.contains("sekai-keys"),
            "kako lock entry must name envelope-keys, not sekai-keys:\n{kako_pkg}"
        );
    }

    #[test]
    fn sekai_adapter_and_client_stay_optional_on_a_tagged_pin() {
        let kako = crate_toml("kako");
        assert!(
            kako.contains("optional = true") && kako.contains("kako-source-sekai"),
            "kako must take kako-source-sekai as an optional feature:\n{kako}"
        );
        let adapter = crate_toml("kako-source-sekai");
        assert!(
            adapter.contains("optional = true") && adapter.contains("sekai-client"),
            "sekai-client must stay optional on kako-source-sekai:\n{adapter}"
        );
        let pin = adapter
            .lines()
            .find(|line| line.contains("sekai-client =") && line.contains("git ="))
            .expect("sekai-client git pin");
        assert!(
            pin.contains("tag =") && !pin.contains("rev ="),
            "sekai-client must pin a tagged sekai-chisei release:\n{pin}"
        );
    }

    #[test]
    fn run_loop_sources_do_not_name_sql_engines() {
        let kako_src = workspace_root().join("crates/kako/src");
        for file in ["lib.rs", "run.rs", "local.rs", "pool.rs"] {
            let text = fs::read_to_string(kako_src.join(file)).unwrap();
            for needle in ["duckdb::", "mizuchi::", "arrow::", "kekkai::"] {
                assert!(
                    !text.contains(needle),
                    "{file} must not name {needle}:\n{text}"
                );
            }
        }
    }
}
