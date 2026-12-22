use crate::Error;
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
use rustix::process::geteuid;
use std::{fs::File, os::unix::fs::MetadataExt};
use tokio::sync::OwnedSemaphorePermit;

const DIRECTORY: OFlags = OFlags::DIRECTORY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

pub struct Staging(File);

impl Staging {
    pub fn open(path: &str) -> Result<Self, Error> {
        if path.len() > 4096 {
            return Err(Error::Invalid);
        }
        let mut dir = fs::open("/", DIRECTORY, Mode::empty())?;
        for name in path.strip_prefix('/').ok_or(Error::Invalid)?.split('/') {
            if matches!(name, "" | "." | "..") {
                return Err(Error::Invalid);
            }
            dir = fs::openat(&dir, name, DIRECTORY, Mode::empty())?;
        }
        let dir = File::from(dir);
        let meta = dir.metadata()?;
        if meta.uid() != geteuid().as_raw() || meta.mode() & 0o7777 != 0o700 {
            return Err(Error::Invalid);
        }
        Ok(Self(dir))
    }

    fn check_entries(&self, expected: Option<&[u8]>) -> Result<(), Error> {
        let mut expected = expected;
        for entry in Dir::read_from(&self.0)? {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if name != b"." && name != b".." && expected.take() != Some(name) {
                return Err(Error::Invalid);
            }
        }
        if expected.is_some() {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    pub fn upload(&self, limit: u64) -> Result<Upload, Error> {
        self.check_entries(Some(b"data"))?;
        let stat = fs::statat(&self.0, "data", AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(Error::Invalid);
        }
        let file = File::from(fs::openat(
            &self.0,
            "data",
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let meta = file.metadata()?;
        if !meta.is_file()
            || meta.nlink() != 1
            || meta.uid() != geteuid().as_raw()
            || meta.len() > limit
        {
            return Err(Error::Invalid);
        }
        Ok(Upload {
            file: file.into(),
            size: meta.len(),
        })
    }

    pub fn check_empty(&self) -> Result<(), Error> {
        self.check_entries(None)
    }

    pub fn download(&self) -> Result<Download<'_>, Error> {
        let file = File::from(fs::openat(
            &self.0,
            "data",
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        Ok(Download {
            dir: Some(&self.0),
            file: file.into(),
        })
    }
}

pub struct Upload {
    pub file: tokio::fs::File,
    pub size: u64,
}

pub struct Download<'a> {
    dir: Option<&'a File>,
    pub file: tokio::fs::File,
}

impl Download<'_> {
    pub fn finish(mut self) {
        self.dir = None;
    }
}

impl Drop for Download<'_> {
    fn drop(&mut self) {
        if let Some(dir) = self.dir {
            let _ = fs::unlinkat(dir, "data", AtFlags::empty());
        }
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(_: rustix::io::Errno) -> Self {
        Self::Invalid
    }
}

/// Transfer ownership of the admission slot to the blocking job and
/// back to the publisher. Keep it through publication even if the byte
/// buffer has moved into a batch.
pub struct BufferedUpload {
    pub bytes: Vec<u8>,
    _admission: OwnedSemaphorePermit,
}

impl Upload {
    // One blocking job per small input, including the EOF check. The owned
    // buffer outlives the caller's staging file and cannot subsequently change.
    pub async fn read_exact(self, permit: OwnedSemaphorePermit) -> Result<BufferedUpload, Error> {
        use std::io::Read;
        let file = self.file.into_std().await;
        // A timed-out caller drops its future, but a blocking job can keep
        // running with a descriptor and allocation. Charge it until it exits.
        tokio::task::spawn_blocking(move || {
            let mut bytes = Vec::with_capacity(self.size as usize + 1);
            file.take(self.size + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 != self.size {
                return Err(Error::Invalid);
            }
            Ok(BufferedUpload {
                bytes,
                _admission: permit,
            })
        })
        .await
        .map_err(|_| Error::Backend)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn exact_upload_rejects_growth_and_truncation() {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        for changed in [2, 4] {
            let permit = slots.clone().acquire_owned().await.unwrap();
            let file = tempfile::tempfile().unwrap();
            file.set_len(3).unwrap();
            let upload = Upload {
                size: 3,
                file: file.try_clone().unwrap().into(),
            };
            file.set_len(changed).unwrap();
            assert!(matches!(
                upload.read_exact(permit).await,
                Err(Error::Invalid)
            ));
        }
    }

    #[tokio::test]
    async fn moving_the_payload_keeps_the_slot_until_publication_finishes() {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slots.clone().acquire_owned().await.unwrap();
        {
            let upload = Upload {
                size: 0,
                file: tempfile::tempfile().unwrap().into(),
            };
            let buffered = upload.read_exact(permit).await.unwrap();
            drop(buffered.bytes);
            assert_eq!(slots.available_permits(), 0);
        }
        assert_eq!(slots.available_permits(), 1);
    }

    #[test]
    fn cancelled_read_occupies_its_slot_until_the_blocking_job_exits() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let slots = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = slots.clone().acquire_owned().await.unwrap();
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || wait.recv());
            let upload = Upload {
                size: 0,
                file: tempfile::tempfile().unwrap().into(),
            };
            tokio::select! {
                biased;
                _ = upload.read_exact(permit) => panic!("read bypassed the occupied thread"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(slots.available_permits(), 0);
            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            slots.acquire().await.unwrap().forget();
        });
    }
}
