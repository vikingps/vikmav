use std::sync::Arc;
use vikmav::{
    Limits, Policy, Session,
    io::Http,
    providers::osv::{Osv, Package, Projection, Query},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = Session::new(Osv, Arc::new(Http::new()?), Limits::default())?;
    let query = Query {
        packages: [
            Package::new("Go", "golang.org/x/text", "v0.3.7"),
            Package::new("Go", "golang.org/x/net", "v0.37.0"),
        ]
        .into(),
        projection: Projection::Full,
    };
    let answer = session.execute(&query, Policy::default()).await?;
    for (package, ids) in answer.value.matches {
        println!("{} @ {}: {}", package.name, package.version, ids.join(", "));
    }
    println!("{}", serde_json::to_string_pretty(&answer.explain)?);
    Ok(())
}
