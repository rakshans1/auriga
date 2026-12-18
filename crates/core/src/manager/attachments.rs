//! Only admission may resolve files. Queue immutable pixels, never a mutable pathname.
use super::*;
use crate::images::{MAX_BYTES, MAX_IMAGES, MAX_TOTAL, normalize_path_bytes, validate_inline};
use rustix::fs::{Mode, OFlags, open, openat};
use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Component;

impl Inner {
    pub(super) async fn prepare_input(&self, info: &SessionInfo, input: Input) -> Result<Input> {
        if input.images.is_empty() {
            return Ok(input);
        }
        if info.strict_resume {
            validate_strict_input(&input)?;
        }
        if !self.driver(&info.provider)?.supports_images() {
            return Err(Failure::new(
                FailureClass::ProviderError,
                "unsupported: this driver does not accept images",
            )
            .into());
        }
        let cwd = info.cwd.clone();
        let dirs = info.policy.allow_dirs.clone();
        tokio::task::spawn_blocking(move || snapshot(input, &cwd, &dirs))
            .await
            .map_err(|_| invalid())?
    }
}

fn invalid() -> CoreError {
    CoreError::InvalidParams("invalid or inaccessible image attachment".into())
}

fn snapshot(mut input: Input, cwd: &str, dirs: &[String]) -> Result<Input> {
    if input.images.len() > MAX_IMAGES {
        return Err(invalid());
    }
    let mut remaining = MAX_TOTAL;
    for image in &mut input.images {
        match (&image.data, &image.path) {
            (Some(data), None) => {
                // Budget the original bytes as well as the converted payload below.
                let size = data.trim_end_matches('=').len() * 3 / 4;
                remaining = remaining.checked_sub(size).ok_or_else(invalid)?;
            }
            (None, Some(path)) => {
                let bytes = read_file(Path::new(path), cwd, dirs, remaining.min(MAX_BYTES))?;
                remaining -= bytes.len();
                *image = normalize_path_bytes(&bytes, &image.media_type)?;
            }
            _ => return Err(invalid()),
        }
    }
    validate_inline(&input)?;
    Ok(input)
}

fn read_file(path: &Path, cwd: &str, dirs: &[String], limit: usize) -> Result<Vec<u8>> {
    let permitted = std::iter::once(cwd)
        .chain(dirs.iter().map(String::as_str))
        .any(|dir| {
            let root = Path::new(dir);
            root.is_absolute() && root.parent().is_some() && path.starts_with(root)
        });
    if !permitted || path.components().any(|c| c == Component::ParentDir) {
        return Err(invalid());
    }
    // Only expand macOS's fixed system aliases, never a caller-controlled link.
    #[cfg(target_os = "macos")]
    let expanded = ["/tmp", "/var", "/etc"].into_iter().find_map(|alias| {
        path.strip_prefix(alias)
            .ok()
            .map(|tail| Path::new("/private").join(&alias[1..]).join(tail))
    });
    #[cfg(target_os = "macos")]
    let path = expanded.as_deref().unwrap_or(path);

    // Keep each parent open through the next lookup. NOFOLLOW applies to every
    // component, including the root supplied by the session. Never wait on FIFOs.
    let flags =
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let mut fd = open("/", flags | OFlags::DIRECTORY, Mode::empty()).map_err(|_| invalid())?;
    let mut parts = path.components().skip(1).peekable();
    while let Some(Component::Normal(name)) = parts.next() {
        let options = if parts.peek().is_some() {
            flags | OFlags::DIRECTORY
        } else {
            flags
        };
        fd = openat(&fd, name, options, Mode::empty()).map_err(|_| invalid())?;
    }
    let file = File::from(fd);
    let meta = file.metadata().map_err(|_| invalid())?;
    if !meta.is_file() || meta.nlink() != 1 || meta.len() == 0 || meta.len() > limit as u64 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.len() > limit || bytes.is_empty() {
        return Err(invalid());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn file_access_is_bounded_and_confined() {
        let tmp = tempfile::tempdir().unwrap();
        let work = tmp.path().join("work");
        let extra = tmp.path().join("work-extra");
        fs::create_dir(&work).unwrap();
        fs::create_dir(&extra).unwrap();
        let cwd = work.to_str().unwrap();
        let file = extra.join("x");
        fs::write(&file, b"1234").unwrap();
        let allow = [extra.display().to_string()];
        assert_eq!(read_file(&file, cwd, &allow, 4).unwrap(), b"1234");
        assert!(read_file(&file, cwd, &allow, 3).is_err());
        symlink(&file, work.join("link")).unwrap();
        symlink(&extra, work.join("dir")).unwrap();
        fs::write(work.join("empty"), []).unwrap();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(work.join("fifo"))
                .status()
                .unwrap()
                .success()
        );
        for path in [
            file.clone(),
            work.join("../work-extra/x"),
            work.join("link"),
            work.join("dir/x"),
            work.join("fifo"),
            work.join("empty"),
            work.clone(),
            "x".into(),
        ] {
            assert!(read_file(&path, cwd, &[], MAX_BYTES).is_err());
        }
        fs::hard_link(&file, work.join("hard")).unwrap();
        assert!(read_file(&work.join("hard"), cwd, &[], MAX_BYTES).is_err());
    }
}
