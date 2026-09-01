//! Test rozdzielonych katalogów: archiwa w jednym, wynik w drugim.

use std::{path::PathBuf, time::Duration};

use cap_std::{ambient_authority, fs::Dir};
use nudl::{cli::Selector, client::NuClientBuilder, download::Downloader};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("rustls"))?;

    let base = PathBuf::from(std::env::args().nth(1).expect("podaj katalog bazowy"));
    let out = base.join("out");
    let work = base.join("work");
    std::fs::create_dir_all(&out)?;
    std::fs::create_dir_all(&work)?;

    let client = NuClientBuilder::new().build()?;
    let region = "EU".to_owned();
    client.validate_region("HM", &region).await?;
    let guid = client.get_guid(&region).await?;
    let cars = client.get_cars(&region, &guid, "HM").await?;

    let selector = Selector::Model("Bayon_EU".to_owned());
    let car = cars
        .iter()
        .find(|c| selector.matches_car(c))
        .expect("brak modelu");
    let firmware = client.get_firmware_info(&region, car).await?;

    let authority = ambient_authority();
    let (downloader, mut rx) = Downloader::new_split(
        Dir::open_ambient_dir(&out, authority)?,
        Dir::open_ambient_dir(&work, authority)?,
        client,
        car.clone(),
        firmware,
        4,
        3,
        false,
    );

    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    let secs: u64 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(25);
    match tokio::time::timeout(Duration::from_secs(secs), downloader.download()).await {
        Ok(r) => println!("pobieranie zakończone: {r:?}"),
        Err(_) => println!("przerwane po {secs} s (celowo)"),
    }

    Ok(())
}
