use super::*;

impl JsonlStorageAdapter {
    fn history_snapshot_journal(&self, info: &Info) -> PathBuf {
        self.session_dir(info).join("chat_history.rebase.json")
    }

    pub(super) fn lock_history_snapshot(&self, info: &Info) -> io::Result<std::fs::File> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.summary_lock_file(info))?;
        lock.lock_exclusive()?;
        Ok(lock)
    }

    pub(super) fn recover_history_snapshot_locked(&self, info: &Info) -> io::Result<()> {
        let journal = self.history_snapshot_journal(info);
        let bytes = match std::fs::read(&journal) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut summary = self.read_summary_raw_sync(info)?;
        if summary.history_base.is_some() {
            let messages: Vec<ConversationItem> = serde_json::from_slice(&bytes)?;
            super::super::write_jsonl_atomic(&self.chat_file(info), &messages)?;
            summary.history_base = None;
            summary.inherited_prefix_len = None;
            summary.num_chat_messages = messages.len();
            summary.chat_format_version = summary.chat_format_version.max(CHAT_FORMAT_VERSION);
            summary.updated_at = chrono::Utc::now();
            summary.cwd_switch_bookkeeping_generation =
                summary.cwd_switch_bookkeeping_generation.max(
                    messages
                        .iter()
                        .filter_map(ConversationItem::working_directory_switch_generation)
                        .max()
                        .unwrap_or(0),
                );
            self.write_summary_sync(info, &summary)?;
        }
        std::fs::remove_file(&journal)?;
        super::super::sync_parent_dir_durable(&journal)
    }

    pub(crate) fn write_history_snapshot_sync(
        &self,
        info: &Info,
        messages: &[ConversationItem],
    ) -> io::Result<()> {
        let _lock = self.lock_history_snapshot(info)?;
        self.recover_history_snapshot_locked(info)?;
        let mut summary = self.read_summary_raw_sync(info)?;
        let mut local = messages;
        if let Some(base) = &summary.history_base {
            let ancestor = Info {
                id: acp::SessionId::new(base.session_id.clone()),
                cwd: base.source_cwd.clone(),
            };
            let mut prefix = self.resolve_chat_history_for_session_inner(
                &ancestor,
                &mut vec![info.id.to_string()],
            )?;
            if let Some(target_idx) = base.inclusive_prompt_index {
                let keep =
                    crate::sampling::conversation_truncate_for_prompt(&prefix, target_idx + 1);
                prefix.truncate(keep);
            }
            let matches_prefix = match messages.get(..prefix.len()) {
                Some(candidate) => serde_json::to_vec(candidate)? == serde_json::to_vec(&prefix)?,
                None => false,
            };
            if !matches_prefix {
                super::super::write_bytes_atomic(
                    &self.history_snapshot_journal(info),
                    &serde_json::to_vec(messages)?,
                )?;
                return self.recover_history_snapshot_locked(info);
            }
            local = &messages[prefix.len()..];
        }
        super::super::write_jsonl_atomic(&self.chat_file(info), local)?;
        summary.num_chat_messages = messages.len();
        summary.chat_format_version = summary.chat_format_version.max(CHAT_FORMAT_VERSION);
        summary.updated_at = chrono::Utc::now();
        summary.cwd_switch_bookkeeping_generation = summary.cwd_switch_bookkeeping_generation.max(
            messages
                .iter()
                .filter_map(ConversationItem::working_directory_switch_generation)
                .max()
                .unwrap_or(0),
        );
        self.write_summary_sync(info, &summary)
    }
}
