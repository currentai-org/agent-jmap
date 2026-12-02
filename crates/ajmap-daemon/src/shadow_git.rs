//! Isolated Shadow Git Workspace Engine.
//!
//! Captures a workspace's complete state (tracked modifications, staged changes, deletions,
//! AND untracked non-ignored files) into a content-addressed Git bundle + unified diff +
//! `changedFiles` manifest using an ephemeral shadow bare repository (`shadow.git`),
//! read-only `objects/info/alternates`, and an ephemeral `GIT_INDEX_FILE`.
//!
//! **Zero-pollution guarantee:** This engine NEVER modifies the user's real `.git/index`,
//! `.git/HEAD`, `.git/refs`, `.git/objects`, or `git status`. It also falls back gracefully
//! on unborn Git repositories and non-Git directories.

use ajmap_protocol::{ChangedFile, FileChangeStatus, WorkspaceSnapshot};
use chrono::Utc;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use uuid::Uuid;

/// Sentinel base commit SHA used when capturing an unborn Git repository or non-Git directory.
pub const EMPTY_BASE_COMMIT_SHA: &str = "0000000000000000000000000000000000000000";

/// Git's well-known empty tree object SHA-1.
pub const GIT_EMPTY_TREE_SHA: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

/// Internal ref name placed inside ephemeral shadow Git bundles.
pub const SHADOW_SNAPSHOT_REF: &str = "refs/ajmap/snapshot";

/// Errors returned by [`ShadowGit`].
#[derive(Debug, thiserror::Error)]
pub enum ShadowGitError {
    #[error("workspace path does not exist: {0}")]
    MissingWorkspace(PathBuf),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("git command `{cmd}` failed (status {status:?}): {stderr}")]
    GitCommand {
        cmd: String,
        status: Option<i32>,
        stderr: String,
    },
    #[error("workspace has uncommitted local changes ({} files); pass --force, --merge, or --worktree (safety snapshot: {safety_snapshot_path:?})", dirty_files.len())]
    DirtyWorkspace {
        dirty_files: Vec<String>,
        safety_snapshot_path: Option<PathBuf>,
    },
    #[error("base commit '{0}' not found in target repository; fetch origin or restore into a matching clone")]
    MissingBaseCommit(String),
    #[error("3-way merge conflict in {} file(s): {}; workspace left untouched", conflicts.len(), conflicts.join(", "))]
    MergeConflict {
        conflicts: Vec<String>,
        safety_snapshot_path: Option<PathBuf>,
    },
    #[error("snapshot has no bundle blob attached")]
    MissingBundle,
    #[error("target worktree or branch restore requires a Git repository at {0}")]
    NotAGitRepo(PathBuf),
}

/// Discovered metadata about a local workspace directory.
#[derive(Debug, Clone)]
pub struct WorkspaceInfo {
    pub is_git_repo: bool,
    pub work_root: PathBuf,
    pub real_git_dir: Option<PathBuf>,
    pub head_sha: Option<String>,
    pub branch: Option<String>,
    pub repo_remote: Option<String>,
    pub repo_fingerprint: Option<String>,
}

/// Result of capturing a workspace via [`ShadowGit::capture`].
#[derive(Debug, Clone)]
pub struct CapturedSnapshot {
    pub workspace_info: WorkspaceInfo,
    pub base_commit_sha: String,
    pub tree_sha: String,
    pub bundle_bytes: Vec<u8>,
    pub patch_bytes: Option<Vec<u8>>,
    pub changed_files: Vec<ChangedFile>,
}

/// Options controlling [`ShadowGit::restore_snapshot`].
#[derive(Debug, Clone)]
pub struct RestoreOptions {
    /// Overwrite uncommitted local changes after taking a safety snapshot.
    pub force: bool,
    /// Attempt a 3-way Git merge (`git merge-tree --write-tree`) when local edits or HEAD diverge.
    pub three_way_merge: bool,
    /// Automatically capture a local safety snapshot bundle before mutating a dirty workspace.
    pub create_safety_snapshot: bool,
    /// Directory where safety snapshot bundles are written.
    pub safety_dir: Option<PathBuf>,
    /// If set, create an isolated `git worktree` at this path and restore into it instead of the main tree.
    pub target_worktree: Option<PathBuf>,
    /// If set, import the snapshot commit onto this local Git branch without touching the current working tree.
    pub target_branch: Option<String>,
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            force: false,
            three_way_merge: false,
            create_safety_snapshot: true,
            safety_dir: None,
            target_worktree: None,
            target_branch: None,
        }
    }
}

/// Summary returned by [`ShadowGit::restore_snapshot`].
#[derive(Debug, Clone)]
pub struct RestoreReport {
    pub restored_path: PathBuf,
    pub snapshot_id: String,
    pub tree_sha: String,
    pub base_commit_sha: String,
    pub strategy: String,
    pub safety_snapshot_path: Option<PathBuf>,
    pub created_branch: Option<String>,
    pub applied_files: usize,
}

/// Isolated Shadow Git engine.
pub struct ShadowGit;

impl ShadowGit {
    /// Inspects a workspace directory read-only (`--no-optional-locks`) to gather Git metadata
    /// and a privacy-preserving `repo_fingerprint`.
    pub fn inspect(workspace: &Path) -> Result<WorkspaceInfo, ShadowGitError> {
        if !workspace.exists() {
            return Err(ShadowGitError::MissingWorkspace(workspace.to_path_buf()));
        }
        let canonical = std::fs::canonicalize(workspace)?;

        let toplevel = run_git_readonly(&canonical, &["rev-parse", "--show-toplevel"]);
        match toplevel {
            Ok(root_str) => {
                let work_root = PathBuf::from(root_str.trim());
                // Use `--git-common-dir` so linked `git worktree` checkouts resolve to the shared
                // `.git/objects` store rather than `.git/worktrees/<name>`.
                let real_git_dir = run_git_readonly(
                    &work_root,
                    &["rev-parse", "--path-format=absolute", "--git-common-dir"],
                )
                .or_else(|_| run_git_readonly(&work_root, &["rev-parse", "--absolute-git-dir"]))
                .ok()
                .map(|s| PathBuf::from(s.trim()));
                let head_sha = run_git_readonly(&work_root, &["rev-parse", "--verify", "HEAD"])
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let branch = run_git_readonly(&work_root, &["symbolic-ref", "--short", "HEAD"])
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let repo_remote = run_git_readonly(&work_root, &["remote", "get-url", "origin"])
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());

                let repo_fingerprint = compute_repo_fingerprint(
                    repo_remote.as_deref(),
                    &work_root,
                    true,
                );

                Ok(WorkspaceInfo {
                    is_git_repo: true,
                    work_root,
                    real_git_dir,
                    head_sha,
                    branch,
                    repo_remote,
                    repo_fingerprint: Some(repo_fingerprint),
                })
            }
            Err(_) => {
                let repo_fingerprint = compute_repo_fingerprint(None, &canonical, false);
                Ok(WorkspaceInfo {
                    is_git_repo: false,
                    work_root: canonical,
                    real_git_dir: None,
                    head_sha: None,
                    branch: None,
                    repo_remote: None,
                    repo_fingerprint: Some(repo_fingerprint),
                })
            }
        }
    }

    /// Captures the complete current state of `workspace` (tracked edits, staged changes,
    /// deletions, and untracked non-ignored files) into a Git bundle + unified diff +
    /// `changedFiles` manifest without modifying anything in the user's real `.git/`.
    pub fn capture(workspace: &Path) -> Result<CapturedSnapshot, ShadowGitError> {
        let info = Self::inspect(workspace)?;
        let temp_dir = tempfile::tempdir()?;
        let shadow_git_dir = temp_dir.path().join("shadow.git");
        let shadow_index = temp_dir.path().join("shadow.index");
        let bundle_path = temp_dir.path().join("snapshot.bundle");

        init_shadow_bare_repo(&shadow_git_dir, info.real_git_dir.as_deref(), &info.work_root)?;

        // Seed shadow index from HEAD if present.
        if let Some(ref head_sha) = info.head_sha {
            run_shadow_git(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                &["read-tree", head_sha],
            )?;
        }

        // Stage all tracked modifications, deletions, and untracked non-ignored files into the
        // ephemeral shadow index ONLY.
        run_shadow_git(
            &shadow_git_dir,
            &info.work_root,
            &shadow_index,
            &["add", "--all"],
        )?;

        let tree_sha = run_shadow_git(
            &shadow_git_dir,
            &info.work_root,
            &shadow_index,
            &["write-tree"],
        )?
        .trim()
        .to_string();

        // Collect untracked paths from the real repo (read-only) to accurately tag Untracked vs Added.
        let untracked_set: HashSet<String> = if info.is_git_repo {
            run_git_readonly(
                &info.work_root,
                &[
                    "-c",
                    "core.quotepath=false",
                    "ls-files",
                    "--others",
                    "--exclude-standard",
                ],
            )
            .unwrap_or_default()
            .lines()
            .map(|l| l.to_string())
            .collect()
        } else {
            HashSet::new()
        };

        let (base_commit_sha, snap_commit_sha, patch_bytes, changed_files) =
            if let Some(ref head_sha) = info.head_sha {
                let snap_commit = run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &[
                        "commit-tree",
                        &tree_sha,
                        "-p",
                        head_sha,
                        "-m",
                        "ajmap-snapshot",
                    ],
                )?
                .trim()
                .to_string();

                run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["update-ref", SHADOW_SNAPSHOT_REF, &snap_commit],
                )?;

                let range = format!("{head_sha}..{SHADOW_SNAPSHOT_REF}");
                run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["bundle", "create", &bundle_path.to_string_lossy(), &range],
                )?;

                let patch = run_shadow_git_bytes(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["diff", "--binary", head_sha, &snap_commit],
                )?;

                let diff_status = run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &[
                        "-c",
                        "core.quotepath=false",
                        "diff",
                        "--name-status",
                        head_sha,
                        &snap_commit,
                    ],
                )?;

                let changed = parse_name_status_and_hash(
                    &diff_status,
                    &info.work_root,
                    &untracked_set,
                );

                let patch_opt = if patch.is_empty() { None } else { Some(patch) };
                (head_sha.clone(), snap_commit, patch_opt, changed)
            } else {
                // Unborn git repository or non-git directory -> self-contained root bundle.
                let snap_commit = run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["commit-tree", &tree_sha, "-m", "ajmap-snapshot"],
                )?
                .trim()
                .to_string();

                run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["update-ref", SHADOW_SNAPSHOT_REF, &snap_commit],
                )?;

                run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &[
                        "bundle",
                        "create",
                        &bundle_path.to_string_lossy(),
                        SHADOW_SNAPSHOT_REF,
                    ],
                )?;

                let patch = run_shadow_git_bytes(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &["diff", "--binary", GIT_EMPTY_TREE_SHA, &snap_commit],
                )?;

                let files_out = run_shadow_git(
                    &shadow_git_dir,
                    &info.work_root,
                    &shadow_index,
                    &[
                        "-c",
                        "core.quotepath=false",
                        "ls-tree",
                        "-r",
                        "--name-only",
                        &tree_sha,
                    ],
                )?;

                let mut changed = Vec::new();
                for path in files_out.lines().filter(|l| !l.is_empty()) {
                    changed.push(build_changed_file(
                        &info.work_root,
                        path,
                        FileChangeStatus::Added,
                    ));
                }

                let patch_opt = if patch.is_empty() { None } else { Some(patch) };
                (
                    EMPTY_BASE_COMMIT_SHA.to_string(),
                    snap_commit,
                    patch_opt,
                    changed,
                )
            };

        let _ = snap_commit_sha;
        let bundle_bytes = std::fs::read(&bundle_path)?;

        Ok(CapturedSnapshot {
            workspace_info: info,
            base_commit_sha,
            tree_sha,
            bundle_bytes,
            patch_bytes,
            changed_files,
        })
    }

    /// Safely restores a [`WorkspaceSnapshot`] bundle into `target_workspace` (or an isolated
    /// worktree/branch), protecting uncommitted local work unless `--force` or `--merge` is used.
    pub fn restore_snapshot(
        target_workspace: &Path,
        snapshot: &WorkspaceSnapshot,
        bundle_bytes: &[u8],
        options: &RestoreOptions,
    ) -> Result<RestoreReport, ShadowGitError> {
        if bundle_bytes.is_empty() {
            return Err(ShadowGitError::MissingBundle);
        }

        // Allow restoring into a brand-new non-git directory by creating it if needed.
        if !target_workspace.exists() {
            std::fs::create_dir_all(target_workspace)?;
        }

        let info = Self::inspect(target_workspace)?;
        let temp_dir = tempfile::tempdir()?;
        let bundle_path = temp_dir.path().join("restore.bundle");
        std::fs::write(&bundle_path, bundle_bytes)?;

        // Option 1: Restore into a fresh isolated Git worktree (never touches main working tree).
        if let Some(ref wt_path) = options.target_worktree {
            if !info.is_git_repo {
                return Err(ShadowGitError::NotAGitRepo(info.work_root.clone()));
            }
            let base_ref = if snapshot.base_commit_sha != EMPTY_BASE_COMMIT_SHA
                && git_commit_exists(&info.work_root, &snapshot.base_commit_sha)
            {
                snapshot.base_commit_sha.as_str()
            } else {
                "HEAD"
            };
            run_git_direct(
                &info.work_root,
                &[
                    "worktree",
                    "add",
                    "--detach",
                    &wt_path.to_string_lossy(),
                    base_ref,
                ],
            )?;
            let mut inner_opts = options.clone();
            inner_opts.target_worktree = None;
            inner_opts.target_branch = None;
            inner_opts.create_safety_snapshot = false;
            let mut report = Self::restore_snapshot(wt_path, snapshot, bundle_bytes, &inner_opts)?;
            report.strategy = "worktree".to_string();
            return Ok(report);
        }

        // Option 2: Import snapshot onto a dedicated local Git branch without touching working tree.
        if let Some(ref branch_name) = options.target_branch {
            if !info.is_git_repo {
                return Err(ShadowGitError::NotAGitRepo(info.work_root.clone()));
            }
            let prefix = if options.force { "+" } else { "" };
            let refspec = format!("{prefix}{SHADOW_SNAPSHOT_REF}:refs/heads/{branch_name}");
            run_git_direct(
                &info.work_root,
                &["fetch", &bundle_path.to_string_lossy(), &refspec],
            )
            .map_err(|e| map_missing_base_error(e, &snapshot.base_commit_sha))?;

            return Ok(RestoreReport {
                restored_path: info.work_root,
                snapshot_id: snapshot.id.clone(),
                tree_sha: snapshot.tree_sha.clone(),
                base_commit_sha: snapshot.base_commit_sha.clone(),
                strategy: "branch".to_string(),
                safety_snapshot_path: None,
                created_branch: Some(branch_name.clone()),
                applied_files: snapshot.changed_files.len(),
            });
        }

        // Option 3: Restore into a non-git directory.
        if !info.is_git_repo {
            let shadow_git_dir = temp_dir.path().join("restore-shadow.git");
            let shadow_index = temp_dir.path().join("restore.index");
            init_shadow_bare_repo(&shadow_git_dir, None, &info.work_root)?;

            run_shadow_git(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                &[
                    "fetch",
                    &bundle_path.to_string_lossy(),
                    &format!("{SHADOW_SNAPSHOT_REF}:refs/ajmap/restore"),
                ],
            )
            .map_err(|e| map_missing_base_error(e, &snapshot.base_commit_sha))?;

            run_shadow_git(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                &["read-tree", "refs/ajmap/restore"],
            )?;
            run_shadow_git(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                &["checkout-index", "-a", "-f"],
            )?;

            return Ok(RestoreReport {
                restored_path: info.work_root,
                snapshot_id: snapshot.id.clone(),
                tree_sha: snapshot.tree_sha.clone(),
                base_commit_sha: snapshot.base_commit_sha.clone(),
                strategy: "non-git-extract".to_string(),
                safety_snapshot_path: None,
                created_branch: None,
                applied_files: snapshot.changed_files.len(),
            });
        }

        // Option 4: Direct restore into a Git repository (zero mutation of target `.git/`).
        let dirty_files = list_dirty_files(&info.work_root)?;
        let is_dirty = !dirty_files.is_empty();
        let mut safety_snapshot_path: Option<PathBuf> = None;

        if is_dirty {
            if options.create_safety_snapshot {
                safety_snapshot_path = Some(save_safety_snapshot(
                    &info.work_root,
                    options.safety_dir.as_deref(),
                )?);
            }
            if !options.force && !options.three_way_merge {
                return Err(ShadowGitError::DirtyWorkspace {
                    dirty_files,
                    safety_snapshot_path,
                });
            }
        }

        let shadow_git_dir = temp_dir.path().join("restore-shadow.git");
        let shadow_index = temp_dir.path().join("restore.index");
        init_shadow_bare_repo(&shadow_git_dir, info.real_git_dir.as_deref(), &info.work_root)?;

        // Fetch bundle into isolated shadow repo (reads base objects via alternates, never touches target .git).
        run_shadow_git(
            &shadow_git_dir,
            &info.work_root,
            &shadow_index,
            &[
                "fetch",
                &bundle_path.to_string_lossy(),
                &format!("{SHADOW_SNAPSHOT_REF}:refs/ajmap/restore"),
            ],
        )
        .map_err(|e| map_missing_base_error(e, &snapshot.base_commit_sha))?;

        let snap_commit = run_shadow_git(
            &shadow_git_dir,
            &info.work_root,
            &shadow_index,
            &["rev-parse", "refs/ajmap/restore"],
        )?
        .trim()
        .to_string();

        let snap_tree = run_shadow_git(
            &shadow_git_dir,
            &info.work_root,
            &shadow_index,
            &["rev-parse", &format!("{snap_commit}^{{tree}}")],
        )?
        .trim()
        .to_string();

        let head_matches_base = info.head_sha.as_deref() == Some(snapshot.base_commit_sha.as_str());
        let has_base_in_shadow = snapshot.base_commit_sha != EMPTY_BASE_COMMIT_SHA
            && run_shadow_git(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                &["cat-file", "-e", &format!("{}^{{commit}}", snapshot.base_commit_sha)],
            )
            .is_ok();

        // Decide clean apply vs 3-way merge vs force overwrite.
        let strategy = if options.three_way_merge && has_base_in_shadow && (is_dirty || !head_matches_base) {
            // Build local working tree object in shadow repo.
            let local_index = temp_dir.path().join("local.index");
            if let Some(ref head_sha) = info.head_sha {
                run_shadow_git(&shadow_git_dir, &info.work_root, &local_index, &["read-tree", head_sha])?;
            }
            run_shadow_git(&shadow_git_dir, &info.work_root, &local_index, &["add", "--all"])?;
            let local_tree = run_shadow_git(&shadow_git_dir, &info.work_root, &local_index, &["write-tree"])?
                .trim()
                .to_string();

            // Perform in-memory 3-way merge via `git merge-tree --write-tree`.
            let merge_out = Command::new("git")
                .env("GIT_DIR", &shadow_git_dir)
                .env("GIT_WORK_TREE", &info.work_root)
                .env("GIT_INDEX_FILE", &local_index)
                .args([
                    "merge-tree",
                    "--write-tree",
                    &format!("--merge-base={}", snapshot.base_commit_sha),
                    &local_tree,
                    &snap_tree,
                ])
                .output()?;

            let stdout = String::from_utf8_lossy(&merge_out.stdout).to_string();
            if !merge_out.status.success() {
                let conflicts = parse_merge_tree_conflicts(&stdout);
                return Err(ShadowGitError::MergeConflict {
                    conflicts,
                    safety_snapshot_path,
                });
            }

            let merged_tree = stdout
                .lines()
                .next()
                .map(|l| l.trim().to_string())
                .filter(|l| !l.is_empty())
                .ok_or_else(|| ShadowGitError::GitCommand {
                    cmd: "git merge-tree --write-tree".to_string(),
                    status: merge_out.status.code(),
                    stderr: String::from_utf8_lossy(&merge_out.stderr).to_string(),
                })?;

            // Apply delta from local_tree -> merged_tree cleanly into working tree.
            apply_tree_delta_to_worktree(
                &shadow_git_dir,
                &info.work_root,
                &local_index,
                Some(&local_tree),
                &merged_tree,
                true,
            )?;
            "three-way-merge".to_string()
        } else if let Some(ref head_sha) = info.head_sha {
            // Apply snap_tree onto working tree while keeping real `.git/index` & `.git/HEAD` untouched!
            apply_tree_delta_to_worktree(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                Some(head_sha),
                &snap_tree,
                options.force,
            )?;
            if options.force && is_dirty {
                "force-overwrite".to_string()
            } else {
                "clean-apply".to_string()
            }
        } else {
            // Unborn target repo -> direct checkout of snap_tree.
            apply_tree_delta_to_worktree(
                &shadow_git_dir,
                &info.work_root,
                &shadow_index,
                None,
                &snap_tree,
                true,
            )?;
            "unborn-apply".to_string()
        };

        Ok(RestoreReport {
            restored_path: info.work_root,
            snapshot_id: snapshot.id.clone(),
            tree_sha: snap_tree,
            base_commit_sha: snapshot.base_commit_sha.clone(),
            strategy,
            safety_snapshot_path,
            created_branch: None,
            applied_files: snapshot.changed_files.len(),
        })
    }
}

/// Applies `target_tree` onto `work_root` using an ephemeral `shadow_index`, without modifying
/// the real `.git/index` or `.git/HEAD`.
fn apply_tree_delta_to_worktree(
    shadow_git_dir: &Path,
    work_root: &Path,
    shadow_index: &Path,
    from_tree: Option<&str>,
    target_tree: &str,
    force: bool,
) -> Result<(), ShadowGitError> {
    if let Some(from) = from_tree {
        // Compute files deleted between `from` and `target_tree` and remove them if present.
        let diff_out = run_shadow_git(
            shadow_git_dir,
            work_root,
            shadow_index,
            &[
                "-c",
                "core.quotepath=false",
                "diff-tree",
                "-r",
                "--name-status",
                from,
                target_tree,
            ],
        )?;
        for line in diff_out.lines() {
            let mut parts = line.splitn(2, '\t');
            let status = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            if status == "D" && !path.is_empty() {
                let full = work_root.join(path);
                if full.exists() {
                    let _ = std::fs::remove_file(&full);
                }
            }
        }

        if force {
            // Load target_tree into shadow_index and force-materialize every file in target_tree.
            run_shadow_git(
                shadow_git_dir,
                work_root,
                shadow_index,
                &["read-tree", target_tree],
            )?;
            run_shadow_git(
                shadow_git_dir,
                work_root,
                shadow_index,
                &["checkout-index", "-a", "-f"],
            )?;
        } else {
            // Seed shadow_index from `from`, refresh its stat cache against `work_root`,
            // and let `git read-tree -m -u` apply modified/added/deleted files cleanly.
            run_shadow_git(
                shadow_git_dir,
                work_root,
                shadow_index,
                &["read-tree", from],
            )?;
            let _ = run_shadow_git(
                shadow_git_dir,
                work_root,
                shadow_index,
                &["update-index", "-q", "--refresh"],
            );
            run_shadow_git(
                shadow_git_dir,
                work_root,
                shadow_index,
                &["read-tree", "-m", "-u", from, target_tree],
            )?;
        }
    } else {
        run_shadow_git(
            shadow_git_dir,
            work_root,
            shadow_index,
            &["read-tree", target_tree],
        )?;
        run_shadow_git(
            shadow_git_dir,
            work_root,
            shadow_index,
            &["checkout-index", "-a", "-f"],
        )?;
    }
    Ok(())
}

fn save_safety_snapshot(
    work_root: &Path,
    safety_dir: Option<&Path>,
) -> Result<PathBuf, ShadowGitError> {
    let captured = ShadowGit::capture(work_root)?;
    let dir = match safety_dir {
        Some(d) => {
            std::fs::create_dir_all(d)?;
            d.to_path_buf()
        }
        None => {
            let fallback = std::env::temp_dir().join("ajmap-safety-snapshots");
            std::fs::create_dir_all(&fallback)?;
            fallback
        }
    };
    let filename = format!(
        "safety-{}-{}.bundle",
        Utc::now().format("%Y%m%dT%H%M%SZ"),
        Uuid::new_v4().simple()
    );
    let path = dir.join(filename);
    std::fs::write(&path, &captured.bundle_bytes)?;
    Ok(path)
}

fn init_shadow_bare_repo(
    shadow_git_dir: &Path,
    real_git_dir: Option<&Path>,
    work_root: &Path,
) -> Result<(), ShadowGitError> {
    let status = Command::new("git")
        .args(["init", "--bare", "-q", &shadow_git_dir.to_string_lossy()])
        .output()?;
    if !status.status.success() {
        return Err(ShadowGitError::GitCommand {
            cmd: "git init --bare".to_string(),
            status: status.status.code(),
            stderr: String::from_utf8_lossy(&status.stderr).to_string(),
        });
    }

    // Wire read-only alternates to the real repo's object store so base commits & blobs are
    // readable without copying or touching `.git/`.
    if let Some(real_git) = real_git_dir {
        let real_objects = real_git.join("objects");
        if real_objects.exists() {
            let alternates = shadow_git_dir.join("objects").join("info").join("alternates");
            if let Some(parent) = alternates.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&alternates, format!("{}\n", real_objects.to_string_lossy()))?;
        }

        // Preserve local `.git/info/exclude` patterns.
        let real_exclude = real_git.join("info").join("exclude");
        let shadow_exclude = shadow_git_dir.join("info").join("exclude");
        if real_exclude.exists() {
            let _ = std::fs::copy(&real_exclude, &shadow_exclude);
        }
    }

    // Append optional `.ajmapignore` rules to shadow exclude.
    let ajmapignore = work_root.join(".ajmapignore");
    if ajmapignore.exists() {
        if let Ok(extra) = std::fs::read_to_string(&ajmapignore) {
            let shadow_exclude = shadow_git_dir.join("info").join("exclude");
            let mut existing = std::fs::read_to_string(&shadow_exclude).unwrap_or_default();
            existing.push('\n');
            existing.push_str(&extra);
            let _ = std::fs::write(&shadow_exclude, existing);
        }
    }

    Ok(())
}

fn run_git_readonly(cwd: &Path, args: &[&str]) -> Result<String, ShadowGitError> {
    let out = Command::new("git")
        .arg("--no-optional-locks")
        .arg("-c")
        .arg("core.fsmonitor=false")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()?;
    if !out.status.success() {
        return Err(ShadowGitError::GitCommand {
            cmd: format!("git {}", args.join(" ")),
            status: out.status.code(),
            stderr: String::from_utf8_lossy(&out.stderr).to_string(),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn run_git_direct(cwd: &Path, args: &[&str]) -> Result<String, ShadowGitError> {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()?;
    if !out.status.success() {
        return Err(ShadowGitError::GitCommand {
            cmd: format!("git {}", args.join(" ")),
            status: out.status.code(),
            stderr: String::from_utf8_lossy(&out.stderr).to_string(),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn run_shadow_git(
    shadow_git_dir: &Path,
    work_root: &Path,
    shadow_index: &Path,
    args: &[&str],
) -> Result<String, ShadowGitError> {
    let bytes = run_shadow_git_bytes(shadow_git_dir, work_root, shadow_index, args)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn run_shadow_git_bytes(
    shadow_git_dir: &Path,
    work_root: &Path,
    shadow_index: &Path,
    args: &[&str],
) -> Result<Vec<u8>, ShadowGitError> {
    let out = Command::new("git")
        .env("GIT_DIR", shadow_git_dir)
        .env("GIT_WORK_TREE", work_root)
        .env("GIT_INDEX_FILE", shadow_index)
        .env("GIT_AUTHOR_NAME", "ajmapd")
        .env("GIT_AUTHOR_EMAIL", "ajmapd@agent-jmap.local")
        .env("GIT_COMMITTER_NAME", "ajmapd")
        .env("GIT_COMMITTER_EMAIL", "ajmapd@agent-jmap.local")
        .args(args)
        .output()?;
    if !out.status.success() {
        return Err(ShadowGitError::GitCommand {
            cmd: format!("git {}", args.join(" ")),
            status: out.status.code(),
            stderr: String::from_utf8_lossy(&out.stderr).to_string(),
        });
    }
    Ok(out.stdout)
}

fn git_commit_exists(work_root: &Path, sha: &str) -> bool {
    run_git_readonly(work_root, &["cat-file", "-e", &format!("{sha}^{{commit}}")]).is_ok()
}

fn list_dirty_files(work_root: &Path) -> Result<Vec<String>, ShadowGitError> {
    let out = run_git_readonly(
        work_root,
        &["-c", "core.quotepath=false", "status", "--porcelain"],
    )?;
    let files = out
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.trim().to_string())
        .collect();
    Ok(files)
}

fn map_missing_base_error(err: ShadowGitError, base_commit_sha: &str) -> ShadowGitError {
    if let ShadowGitError::GitCommand { ref stderr, .. } = err {
        if stderr.contains("Repository lacks these prerequisite commits")
            || stderr.contains("bad object")
        {
            return ShadowGitError::MissingBaseCommit(base_commit_sha.to_string());
        }
    }
    err
}

fn parse_merge_tree_conflicts(stdout: &str) -> Vec<String> {
    let mut conflicts = Vec::new();
    for line in stdout.lines().skip(1) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // `git merge-tree --write-tree` outputs stage lines like: `100644 <oid> <stage>\t<path>`
        // followed by human-readable `CONFLICT (...): ...` lines.
        if let Some((_, path)) = trimmed.split_once('\t') {
            let p = path.to_string();
            if !conflicts.contains(&p) {
                conflicts.push(p);
            }
        }
    }
    if conflicts.is_empty() {
        conflicts.push("(unknown conflict)".to_string());
    }
    conflicts
}

fn parse_name_status_and_hash(
    diff_output: &str,
    work_root: &Path,
    untracked_set: &HashSet<String>,
) -> Vec<ChangedFile> {
    let mut files = Vec::new();
    for line in diff_output.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        if cols.len() < 2 {
            continue;
        }
        let code = cols[0];
        let (status, path) = if code.starts_with('R') && cols.len() >= 3 {
            (FileChangeStatus::Renamed, cols[2])
        } else if code.starts_with('A') {
            if untracked_set.contains(cols[1]) {
                (FileChangeStatus::Untracked, cols[1])
            } else {
                (FileChangeStatus::Added, cols[1])
            }
        } else if code.starts_with('D') {
            (FileChangeStatus::Deleted, cols[1])
        } else {
            (FileChangeStatus::Modified, cols[1])
        };

        if status == FileChangeStatus::Deleted {
            files.push(ChangedFile {
                path: path.to_string(),
                status,
                sha256: None,
                byte_size: None,
                executable: None,
            });
        } else {
            files.push(build_changed_file(work_root, path, status));
        }
    }
    files
}

fn build_changed_file(work_root: &Path, rel_path: &str, status: FileChangeStatus) -> ChangedFile {
    let full = work_root.join(rel_path);
    match std::fs::read(&full) {
        Ok(bytes) => {
            let digest = hex::encode(Sha256::digest(&bytes));
            let executable = is_executable(&full);
            ChangedFile {
                path: rel_path.to_string(),
                status,
                sha256: Some(format!("sha256:{digest}")),
                byte_size: Some(bytes.len() as u64),
                executable,
            }
        }
        Err(_) => ChangedFile {
            path: rel_path.to_string(),
            status,
            sha256: None,
            byte_size: None,
            executable: None,
        },
    }
}

#[cfg(unix)]
fn is_executable(path: &Path) -> Option<bool> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .ok()
        .map(|m| (m.permissions().mode() & 0o111) != 0)
}

#[cfg(not(unix))]
fn is_executable(_path: &Path) -> Option<bool> {
    None
}

/// Computes a privacy-preserving `sha256:<hex>` fingerprint for a workspace/repository.
fn compute_repo_fingerprint(remote: Option<&str>, work_root: &Path, is_git: bool) -> String {
    let seed = if let Some(url) = remote {
        normalize_git_remote(url)
    } else if is_git {
        // Fall back to root commit SHA so two local clones without remotes still match!
        run_git_readonly(work_root, &["rev-list", "--max-parents=0", "HEAD"])
            .ok()
            .and_then(|s| s.lines().next().map(|l| format!("root:{}", l.trim())))
            .unwrap_or_else(|| {
                format!(
                    "dir:{}",
                    work_root
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("workspace")
                )
            })
    } else {
        format!(
            "nongit:{}",
            work_root
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("workspace")
        )
    };

    let digest = hex::encode(Sha256::digest(seed.as_bytes()));
    format!("sha256:{digest}")
}

fn normalize_git_remote(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/').trim_end_matches(".git");
    if let Some(rest) = trimmed.strip_prefix("git@") {
        // git@github.com:org/repo -> github.com/org/repo
        return rest.replacen(':', "/", 1).to_lowercase();
    }
    trimmed
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_start_matches("ssh://")
        .to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ajmap_protocol::WorkspaceSnapshot;

    fn init_test_repo(dir: &Path) -> String {
        run_git_direct(dir, &["init", "-q"]).unwrap();
        run_git_direct(dir, &["config", "user.name", "Test User"]).unwrap();
        run_git_direct(dir, &["config", "user.email", "test@example.com"]).unwrap();
        std::fs::write(dir.join("README.md"), "# Demo\n").unwrap();
        std::fs::write(dir.join("lib.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
        run_git_direct(dir, &["add", "."]).unwrap();
        run_git_direct(dir, &["commit", "-m", "initial"]).unwrap();
        run_git_readonly(dir, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string()
    }

    #[test]
    fn non_git_directory_capture_and_restore() {
        let src = tempfile::tempdir().unwrap();
        std::fs::write(src.path().join("notes.txt"), "hello non-git\n").unwrap();
        std::fs::create_dir_all(src.path().join("sub")).unwrap();
        std::fs::write(src.path().join("sub/data.json"), "{\"ok\":true}\n").unwrap();

        let cap = ShadowGit::capture(src.path()).unwrap();
        assert!(!cap.workspace_info.is_git_repo);
        assert_eq!(cap.base_commit_sha, EMPTY_BASE_COMMIT_SHA);
        assert_eq!(cap.changed_files.len(), 2);

        let dst = tempfile::tempdir().unwrap();
        let snap = WorkspaceSnapshot {
            id: "snap_nongit".to_string(),
            thread_id: "thr_1".to_string(),
            parent_snapshot_id: None,
            base_commit_sha: cap.base_commit_sha.clone(),
            tree_sha: cap.tree_sha.clone(),
            bundle_blob_id: Some("sha256:dummy".to_string()),
            patch_blob_id: None,
            changed_files: cap.changed_files.clone(),
            captured_by_ade: "test".to_string(),
            device_id: None,
            encryption: None,
            created_at: Utc::now(),
        };

        let report =
            ShadowGit::restore_snapshot(dst.path(), &snap, &cap.bundle_bytes, &RestoreOptions::default())
                .unwrap();
        assert_eq!(report.strategy, "non-git-extract");
        assert_eq!(
            std::fs::read_to_string(dst.path().join("notes.txt")).unwrap(),
            "hello non-git\n"
        );
        assert_eq!(
            std::fs::read_to_string(dst.path().join("sub/data.json")).unwrap(),
            "{\"ok\":true}\n"
        );
    }

    #[test]
    fn dirty_workspace_protection_safety_snapshot_and_three_way_merge() {
        let tmp = tempfile::tempdir().unwrap();
        let repo_a = tmp.path().join("repo-a");
        let repo_b = tmp.path().join("repo-b");
        let safety_dir = tmp.path().join("safety");
        std::fs::create_dir_all(&repo_a).unwrap();

        let _base = init_test_repo(&repo_a);
        // Clone repo_a -> repo_b
        run_git_direct(
            tmp.path(),
            &[
                "clone",
                "-q",
                &repo_a.to_string_lossy(),
                &repo_b.to_string_lossy(),
            ],
        )
        .unwrap();

        // Edit lib.rs in Repo A
        std::fs::write(repo_a.join("lib.rs"), "pub fn v() -> i32 { 42 }\n").unwrap();
        let cap = ShadowGit::capture(&repo_a).unwrap();

        // Make an independent local edit in Repo B (README.md) so Repo B is dirty!
        std::fs::write(repo_b.join("README.md"), "# Demo\nLocal note\n").unwrap();

        let snap = WorkspaceSnapshot {
            id: "snap_dirty".to_string(),
            thread_id: "thr_1".to_string(),
            parent_snapshot_id: None,
            base_commit_sha: cap.base_commit_sha.clone(),
            tree_sha: cap.tree_sha.clone(),
            bundle_blob_id: Some("sha256:dummy".to_string()),
            patch_blob_id: None,
            changed_files: cap.changed_files.clone(),
            captured_by_ade: "test".to_string(),
            device_id: None,
            encryption: None,
            created_at: Utc::now(),
        };

        // 1. Default restore MUST refuse to clobber dirty workspace and MUST create a safety snapshot.
        let err = ShadowGit::restore_snapshot(
            &repo_b,
            &snap,
            &cap.bundle_bytes,
            &RestoreOptions {
                safety_dir: Some(safety_dir.clone()),
                ..RestoreOptions::default()
            },
        )
        .unwrap_err();
        match err {
            ShadowGitError::DirtyWorkspace {
                safety_snapshot_path,
                ..
            } => {
                let p = safety_snapshot_path.expect("safety snapshot created");
                assert!(p.exists());
            }
            other => panic!("expected DirtyWorkspace, got {other:?}"),
        }
        // Local edit still intact
        assert!(std::fs::read_to_string(repo_b.join("README.md"))
            .unwrap()
            .contains("Local note"));

        // 2. Three-way merge combines Repo A's `lib.rs` and Repo B's `README.md` cleanly!
        let report = ShadowGit::restore_snapshot(
            &repo_b,
            &snap,
            &cap.bundle_bytes,
            &RestoreOptions {
                three_way_merge: true,
                safety_dir: Some(safety_dir),
                ..RestoreOptions::default()
            },
        )
        .unwrap();
        assert_eq!(report.strategy, "three-way-merge");
        assert_eq!(
            std::fs::read_to_string(repo_b.join("lib.rs")).unwrap(),
            "pub fn v() -> i32 { 42 }\n"
        );
        assert!(std::fs::read_to_string(repo_b.join("README.md"))
            .unwrap()
            .contains("Local note"));
    }
}
