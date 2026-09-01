// SPDX-FileCopyrightText: 2024-2026 Andrew Gunnerson
// SPDX-License-Identifier: GPL-3.0-only

//! Library interface for downloading HMG infotainment firmware.
//!
//! This is the same functionality that the `nudl` command line tool is built
//! on. It is exposed as a library so that other frontends can reuse the client,
//! downloader, and verifier without reimplementing them or scraping the CLI's
//! terminal output.
//!
//! ```no_run
//! use cap_std::{ambient_authority, fs::Dir};
//! use nudl::{
//!     cli::{Brand, Selector},
//!     client::NuClientBuilder,
//!     download::Downloader,
//! };
//!
//! # async fn example() -> anyhow::Result<()> {
//! let client = NuClientBuilder::new().build()?;
//! let region = client.get_region().await?;
//! let brand = Brand::Hyundai.as_code_str();
//!
//! client.validate_region(brand, &region).await?;
//! let guid = client.get_guid(&region).await?;
//!
//! let cars = client.get_cars(&region, &guid, brand).await?;
//! let selector = Selector::Model("Bayon_EU".to_owned());
//! let car = cars.iter().find(|c| selector.matches_car(c)).unwrap();
//!
//! // The total download size is known before anything is written to disk.
//! let firmware = client.get_firmware_info(&region, car).await?;
//! println!("{} bytes", firmware.size);
//!
//! let directory = Dir::open_ambient_dir(".", ambient_authority())?;
//! let (downloader, mut progress_rx) = Downloader::new(
//!     directory,
//!     client,
//!     car.clone(),
//!     firmware,
//!     4,
//!     3,
//!     false,
//! );
//!
//! // Dropping the returned future cancels the download. Partial downloads are
//! // resumable by running it again with the same directory.
//! let handle = downloader.download();
//! tokio::pin!(handle);
//!
//! loop {
//!     tokio::select! {
//!         r = &mut handle => break r?,
//!         Some(msg) = progress_rx.recv() => {
//!             if let nudl::download::ProgressMessage::Download(bytes) = msg {
//!                 println!("+{bytes}");
//!             }
//!         }
//!     }
//! }
//! # Ok(())
//! # }
//! ```

pub mod cancel;
pub mod cli;
pub mod client;
mod constants;
mod crypto;
pub mod download;
pub mod model;
pub mod progress;
pub mod verify;
pub mod version;
