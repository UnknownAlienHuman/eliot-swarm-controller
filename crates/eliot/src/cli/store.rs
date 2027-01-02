//! Offline owner operations on the private local Store.
use super::args::{StoreArgs, StoreCommand};
use super::support::{Failure, print_value_or_human};
use std::path::PathBuf;

pub(crate) fn run_store(
    StoreArgs { command }: StoreArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    match command {
        StoreCommand::Compact => {
            let outcome = eliot_daemon::compact_store_offline(&data_dir, |estimate| {
                diag!(
                    "Store compaction requires an estimated {} bytes (twice the DB and WAL combined). {} bytes are available (DB {} bytes, WAL {} bytes).",
                    estimate.estimated_required_bytes,
                    estimate.available_bytes,
                    estimate.main_database_bytes,
                    estimate.wal_bytes
                );
            })
            .map_err(Failure::for_read)?;
            let value = serde_json::to_value(&outcome)
                .map_err(|_| Failure::new(1, "store compaction response is invalid"))?;
            print_value_or_human(&value, json_output, || {
                outln!("Store compaction complete.");
                outln!("Converted: {}", outcome.converted);
                outln!("Pages reclaimed: {}", outcome.pages_reclaimed);
                outln!("Freelist pages remaining: {}", outcome.freelist_pages);
                if let Some(estimate) = &outcome.estimate {
                    outln!(
                        "Disk preflight: database {} bytes, WAL {} bytes, estimated free space required {} bytes, available {} bytes",
                        estimate.main_database_bytes,
                        estimate.wal_bytes,
                        estimate.estimated_required_bytes,
                        estimate.available_bytes
                    );
                }
            });
            Ok(0)
        }
    }
}
