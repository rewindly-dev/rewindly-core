use std::process::Command;

fn main() {
    for backend in ["mysql", "postgres", "postgres_admin"] {
        let key = match backend {
            "postgres_admin" => "REWINDLY_TEST_POSTGRES_ADMIN_URL".to_owned(),
            _ => format!("REWINDLY_TEST_{}", backend.to_uppercase()),
        };
        println!("cargo:rerun-if-env-changed={key}");
        println!("cargo:rustc-check-cfg=cfg(test_{backend})");
        if std::env::var(key).is_ok_and(|value| {
            if backend == "postgres_admin" {
                !value.is_empty()
            } else {
                value == "1"
            }
        }) {
            println!("cargo:rustc-cfg=test_{backend}");
        }
    }

    // Tell Cargo to rerun this script if the git HEAD changes
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/index");

    // Get the git revision (try multiple sources)
    let git_hash = get_git_hash();

    // Check if there are uncommitted changes (only meaningful for local builds)
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .map(|o| o.status.success() && !o.stdout.is_empty())
        .unwrap_or(false);

    let version = if dirty {
        format!("{}-dirty", git_hash)
    } else {
        git_hash
    };

    println!("cargo:rustc-env=GIT_REVISION={}", version);
}

fn get_git_hash() -> String {
    // Try git command first (works for local builds)
    if let Some(hash) = get_git_hash_from_command() {
        return hash;
    }

    // Fallback to GIT_REVISION environment variable (for CI builds)
    if let Ok(rev) = std::env::var("GIT_REVISION") {
        // Use short hash (first 7 characters) if it's a full hash
        if rev.len() > 7 {
            return rev.chars().take(7).collect();
        }
        return rev;
    }

    "unknown".to_string()
}

fn get_git_hash_from_command() -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()?;

    if output.status.success() {
        let hash = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !hash.is_empty() {
            return Some(hash);
        }
    }

    None
}
