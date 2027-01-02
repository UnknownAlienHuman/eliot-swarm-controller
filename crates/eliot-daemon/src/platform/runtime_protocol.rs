use eliot_core::{Error, ErrorCode, ProcessIdentity, Result};
use eliot_plugin::peer::journal::Binding;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAX_BOOTSTRAP_BYTES: usize = 16 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bootstrap {
    pub(crate) binding: Binding,
    pub(crate) job_name: String,
    #[cfg(target_os = "linux")]
    pub(crate) boot_id: String,
    data_scope: String,
    proof_key: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Hello {
    pub(crate) binding: Binding,
    pub(crate) process: ProcessIdentity,
}

impl Bootstrap {
    pub(crate) fn new(
        binding: Binding,
        job_name: String,
        data_scope: String,
        owner_token: &str,
        #[cfg(target_os = "linux")] boot_id: String,
    ) -> Result<Self> {
        let material = serde_json::to_vec(&(
            "runtime attach v1",
            &binding,
            &job_name,
            &data_scope,
            owner_token,
        ))
        .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime attachment binding"))?;
        Ok(Self {
            binding,
            job_name,
            #[cfg(target_os = "linux")]
            boot_id,
            data_scope,
            proof_key: eliot_core::task_revision_digest(&material),
        })
    }

    pub(crate) fn source_credential(&self) -> String {
        eliot_core::task_revision_digest(format!("runtime source v1:{}", self.proof_key).as_bytes())
    }

    pub(crate) fn endpoint_digest(&self) -> Result<String> {
        let material = serde_json::to_vec(&(&self.job_name, &self.binding, &self.data_scope))
            .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime pipe binding"))?;
        Ok(eliot_core::task_revision_digest(&material))
    }

    pub(crate) async fn send(&self, input: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        write_record(input, self).await
    }

    pub(crate) async fn authenticate(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        identity: &ProcessIdentity,
    ) -> Result<()> {
        write_record(stream, &self.proof_key).await?;
        let hello: Hello = read_record(stream).await?;
        if hello.binding != self.binding || &hello.process != identity {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Runtime pipe did not prove the original start and process identity",
            ));
        }
        Ok(())
    }

    pub(crate) async fn serve_handshake(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        hello: &Hello,
    ) -> Result<()> {
        let proof: String = read_record(stream).await?;
        if proof != self.proof_key {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Runtime attachment authentication failed",
            ));
        }
        write_record(stream, hello).await
    }
}

pub(crate) async fn write_record(
    stream: &mut (impl AsyncWrite + Unpin),
    value: &impl Serialize,
) -> Result<()> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime attachment frame"))?;
    if bytes.len() > MAX_BOOTSTRAP_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidFrame,
            "oversized Runtime attachment frame",
        ));
    }
    stream
        .write_u32(bytes.len() as u32)
        .await
        .map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("write Runtime attachment size: {error}"),
            )
        })?;
    stream.write_all(&bytes).await.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("write Runtime attachment frame: {error}"),
        )
    })?;
    stream.flush().await.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("flush Runtime attachment frame: {error}"),
        )
    })
}

pub(crate) async fn read_record<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<T> {
    let size = stream.read_u32().await.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("read Runtime attachment size: {error}"),
        )
    })? as usize;
    if size > MAX_BOOTSTRAP_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidFrame,
            "oversized Runtime attachment frame",
        ));
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("read Runtime attachment frame: {error}"),
        )
    })?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::new(ErrorCode::InvalidFrame, "invalid Runtime attachment frame"))
}
