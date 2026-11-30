use std::{collections::BTreeSet, sync::Arc};
use vikmav::{
    Limits, Policy, Session,
    io::Http,
    providers::pypi::{Pypi, Release},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = Session::new(Pypi::default(), Arc::new(Http::new()?), Limits::default())?;
    let query = ["0.13.1", "0.14.0", "0.14.1", "0.14.2", "0.14.3"]
        .into_iter()
        .map(|v| Release::new("cachecontrol", v))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let answer = session.execute(&query, Policy::default()).await?;
    for (release, files) in answer.value {
        println!(
            "{} {}: {} files",
            release.project(),
            release.version(),
            files.len()
        );
    }
    println!("{}", serde_json::to_string_pretty(&answer.explain)?);
    Ok(())
}
