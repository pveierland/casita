"""Pinned dependency-rich workspace used for repository-scale comparisons."""
import pathlib
import shutil

FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "fixtures/cargo-worktrees"
CASITA_REVISION = "2a04b98baf460bd117ef7f53c4f544f1839af701"
SYNTHETIC_SIZES = {"small": (6, 120), "medium": (24, 300), "large": (64, 300)}

def synthetic_member_source(index: int, functions: int, seed: int = 0) -> str:
    lines = [
        "//! Generated benchmark member.",
        "mod marker;",
        "pub use marker::MARKER;",
        "",
    ]
    for k in range(functions):
        width = k % 40 + 1
        lines.append(
            f"pub fn f{k}(x: u64) -> u64 {{ (0..{width}).fold(x ^ {index + seed}, "
            f"|a, b| a.wrapping_mul(31).rotate_left(b) ^ {k}) }}"
        )
    lines += [
        "",
        "#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]",
        "pub struct Record { pub id: u64, pub name: String, pub tags: Vec<String> }",
        "",
        "pub fn digest(input: &str) -> u64 {",
        "    let pattern = regex::Regex::new(r\"[a-z]+\").unwrap();",
        "    let words: Vec<_> = pattern.find_iter(input).map(|m| m.as_str().len() as u64).collect();",
        "    itertools::Itertools::sorted(words.into_iter()).fold(0, |a, b| f0(a ^ b))",
        "}",
    ]
    return "\n".join(lines) + "\n"


def generate_synthetic(destination: pathlib.Path, size: str, seed: int = 0) -> list[str]:
    """Writes a workspace: `core`, members in a binary tree over `core`, and `app`.

    A non-zero `seed` changes every member's code but not its dependencies,
    as in an unrelated repository using the same crates.
    """
    count, functions = SYNTHETIC_SIZES[size]
    destination.mkdir(parents=True, exist_ok=True)
    members = ["core"] + [f"m{index:02}" for index in range(1, count)]
    (destination / "Cargo.toml").write_text(
        "[workspace]\nmembers = [\"app\", \"core\", \"m*\"]\nresolver = \"3\"\n\n"
        "[workspace.dependencies]\n"
        "anyhow = \"1\"\nitertools = \"0.14\"\nregex = \"1\"\n"
        "serde = { version = \"1\", features = [\"derive\"] }\nserde_json = \"1\"\n"
        "thiserror = \"2\"\n"
    )
    for index, member in enumerate(members):
        directory = destination / member / "src"
        directory.mkdir(parents=True)
        dependencies = ["anyhow", "itertools", "regex", "serde", "serde_json", "thiserror"]
        manifest = [f"[package]\nname = \"{member}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
                    "[dependencies]"]
        manifest += [f"{dependency}.workspace = true" for dependency in dependencies]
        if index > 0:
            parent = members[(index - 1) // 2]
            manifest.append(f"{parent} = {{ path = \"../{parent}\" }}")
        if member == "core":
            manifest += ["", "[build-dependencies]", "serde_json.workspace = true"]
            (destination / member / "build.rs").write_text(
                "fn main() {\n"
                "    println!(\"cargo::rerun-if-changed=build.rs\");\n"
                "    let out = std::env::var(\"OUT_DIR\").unwrap();\n"
                "    let value = serde_json::json!({\"generated\": true});\n"
                "    std::fs::write(std::path::Path::new(&out).join(\"generated.rs\"),\n"
                "        format!(\"pub const GENERATED: &str = {:?};\", value.to_string())).unwrap();\n"
                "}\n"
            )
        (destination / member / "Cargo.toml").write_text("\n".join(manifest) + "\n")
        source = synthetic_member_source(index, functions, seed)
        if member == "core":
            source += "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));\n"
        (directory / "lib.rs").write_text(source)
        (directory / "marker.rs").write_text(marker_source(member, "0"))
    app = destination / "app"
    (app / "src").mkdir(parents=True)
    manifest = ["[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n", "[dependencies]"]
    manifest += [f"{member} = {{ path = \"../{member}\" }}" for member in members]
    (app / "Cargo.toml").write_text("\n".join(manifest) + "\n")
    body = "\n".join(f"    println!(\"{member}={{}}\", {member}::MARKER);" for member in members)
    (app / "src" / "main.rs").write_text(
        "fn main() {\n" + body + "\n    let _ = core::GENERATED;\n"
        # A path compiled into the binary: outputs restored from another
        # worktree must not carry that worktree's path. In the leaf, as is
        # typical; a library exporting one in its metadata makes every
        # dependent worktree-specific.
        "    println!(\"manifest-dir={}\", env!(\"CARGO_MANIFEST_DIR\"));\n}\n"
    )
    (destination / ".gitignore").write_text("/target\n")
    if size == "small":
        shutil.copyfile(FIXTURES / "synthetic.Cargo.lock", destination / "Cargo.lock")
    return members


def marker_source(member: str, marker: str) -> str:
    return f"pub const MARKER: &str = \"{member}:{marker}\";\n"

