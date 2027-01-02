use super::*;
use crate::platform::data_dir::ensure_private_root;

impl PluginHost {
    pub(super) fn create_instance_dir(&self, key: &AgentKey) -> Result<PathBuf> {
        let plugins = self.state.data_root.join("plugins");
        ensure_private_root(&plugins)?;
        let path = plugins.join(format!(
            "{}-g{}-{}",
            key.id,
            key.generation,
            Ulid::generate()
        ));
        ensure_private_root(&path)?;
        Ok(path)
    }

    pub(super) fn ensure_agent_scratch(&self, agent_id: &str, generation: i64) -> Result<String> {
        let path = crate::router::cleanup::agent_artifact_root(
            &self.state.data_root,
            agent_id,
            generation,
        )?;
        let scratch = path.join("scratch");
        std::fs::create_dir_all(&scratch)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "agent scratch unavailable"))?;
        let scratch = scratch
            .to_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "agent scratch path is not Unicode"))?;
        Ok(eliot_core::display_path(scratch))
    }
}
