use crate::{
    Result,
    workspace::{self, Workspace},
};

pub(crate) fn run() -> Result<()> {
    let meta = Workspace::discover()?.metadata()?;
    let bad = workspace::dependency_violations(&meta);
    for edge in &bad {
        println!("{edge}");
    }
    println!(
        "крейтов {}, запрещённых рёбер {}",
        meta.members().count(),
        bad.len()
    );
    if bad.is_empty() {
        Ok(())
    } else {
        Err("forbidden workspace dependency".into())
    }
}
