// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{Backup, BackupId, PRIVATE_FOLDER};
use crate::{file::fsync_directory, manifest::CURRENT_VERSION_MARKER};

impl Backup {
    /// Removes a backup.
    ///
    /// # Errors
    ///
    /// Returns an error if the backup doesn't exist, an I/O error occurs,
    /// or the engine is poisoned.
    ///
    /// If removing the backup fails, the engine is poisoned, and has to be reopened.
    pub fn remove_backup(&mut self, id: BackupId) -> crate::Result<()> {
        self.check_poisoned()?;
        self.check_backup_exists(id)?;

        self.remove_backups(&[id])
    }

    /// Removes all but the newest `keep` backups (by ID).
    ///
    /// # Errors
    ///
    /// Returns an error if an I/O error occurs, or the engine is poisoned.
    ///
    /// If removing a backup fails, the engine is poisoned, and has to be reopened.
    pub fn prune_old_backups(&mut self, keep: usize) -> crate::Result<()> {
        self.check_poisoned()?;

        let prune_count = self.backups.len().saturating_sub(keep);

        let ids = self
            .backups
            .iter()
            .take(prune_count)
            .map(|backup| backup.id)
            .collect::<Vec<_>>();

        self.remove_backups(&ids)
    }

    /// Removes backups, and then the shared files that are not referenced anymore.
    ///
    /// Poisons the engine if it fails.
    fn remove_backups(&mut self, ids: &[BackupId]) -> crate::Result<()> {
        ids.iter()
            .try_for_each(|&id| self.inner_remove_backup(id))
            .and_then(|()| self.remove_unreferenced_files())
            .inspect_err(|_| {
                self.is_poisoned = true;
            })
    }

    /// Removes a backup's private folder (not its shared files).
    fn inner_remove_backup(&mut self, id: BackupId) -> crate::Result<()> {
        let Some(idx) = self.backups.iter().position(|backup| backup.id == id) else {
            return Err(crate::Error::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("backup #{id} does not exist"),
            )));
        };

        log::info!("Removing backup #{id}");

        let backup_path = self.private_path(id);

        // IMPORTANT: Remove "current" first, that makes the backup non-finalized, thus eligible to be removed
        std::fs::remove_file(backup_path.join(CURRENT_VERSION_MARKER))?;
        fsync_directory(&backup_path)?;

        self.backups.remove(idx);
        self.files.remove(&id);

        std::fs::remove_dir_all(&backup_path)?;
        fsync_directory(self.path.join(PRIVATE_FOLDER))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests;
