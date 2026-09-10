// SPDX-FileCopyrightText: 2024-2026 Andrew Gunnerson
// SPDX-License-Identifier: GPL-3.0-only

use std::{
    collections::VecDeque,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use cap_std::fs::{Dir, Metadata, OpenOptions};
use crc32fast::Hasher;
use flate2::read::DeflateDecoder;
use rawzip::{CompressionMethod, RECOMMENDED_BUFFER_SIZE, ZipArchive};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::mpsc,
    task::{self, JoinSet},
    time,
};
use tokio_stream::StreamExt;
use tracing::{debug, trace, warn};
use zipunsplitlib::{
    file::{JoinedFile, MemoryCowFile, Opener},
    split,
};

use crate::{
    cancel::{CancelOnDrop, check_cancel},
    client::{self, CarInfo, FileInfo, FirmwareInfo, NuClient},
    progress::{THROTTLE_DELAY, ThrottledProgress},
    version::VersionInfo,
};

const DOWNLOAD_EXT: &str = concat!(env!("CARGO_PKG_NAME"), "_download");
const EXTRACT_EXT: &str = concat!(env!("CARGO_PKG_NAME"), "_extract");
const VERIFY_EXT: &str = concat!(env!("CARGO_PKG_NAME"), "_verify");

const RETRY_DELAY: Duration = Duration::from_secs(1);

/// Delete a file, but don't error out if the path doesn't exist.
fn delete_if_exists(directory: &Dir, path: &Path) -> Result<()> {
    if let Err(e) = directory.remove_file(path)
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(e).context(format!("Failed to delete file: {path:?}"));
    }

    Ok(())
}

fn stat_if_exists(directory: &Dir, path: &Path) -> Result<Option<Metadata>> {
    match directory.metadata(path) {
        Ok(m) => Ok(Some(m)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("Failed to stat: {path:?}")),
    }
}

#[derive(Clone, Copy, Debug)]
struct DownloadParams {
    file_index: usize,
    download_index: u32,
    start_offset: u64,
}

#[derive(Clone, Copy, Debug)]
struct PostProcessParams {
    file_index: usize,
    clean_only: bool,
}

#[derive(Debug)]
struct InitialState {
    /// Number of bytes already downloaded. This is based on the sum of the
    /// raw download sizes.
    dl_bytes: u64,
    /// Number of bytes post processed. This is based on the sum of the final
    /// output file sizes.
    pp_bytes: u64,
    /// Number of remaining raw downloads by file.
    dl_remain: Vec<u32>,
    /// Complete set of remaining download tasks.
    dl_tasks: VecDeque<DownloadParams>,
    /// Initial set of post-processing tasks that can be immediately executed.
    /// As download tasks complete and the remaining download count for a file
    /// in `dl_remain` drops to zero, more post-processing tasks will be added.
    pp_tasks: VecDeque<PostProcessParams>,
}

enum TaskResult {
    Download((usize, u32, Result<()>)),
    PostProcess((usize, Result<()>)),
}

pub enum ProgressMessage {
    TotalDownload(u64),
    TotalPostProcess(u64),
    Download(u64),
    PostProcess(u64),
}

struct SubdirOpener {
    dir: Arc<Dir>,
    paths: Vec<PathBuf>,
}

impl Opener for SubdirOpener {
    fn open_split(&mut self, index: usize) -> io::Result<std::fs::File> {
        self.dir.open(&self.paths[index]).map(|f| f.into_std())
    }

    fn num_splits(&self) -> usize {
        self.paths.len()
    }
}

pub struct Downloader {
    /// Katalog, w którym ma wylądować gotowe oprogramowanie.
    output: Arc<Dir>,
    /// Katalog na pobrane archiwa. `None` znaczy „ten sam co wynik”.
    ///
    /// Rozdzielenie ich ma sens, gdy celem jest wolny nośnik wymienny:
    /// archiwa lądują wtedy na szybkim dysku, a na nośnik trafia wyłącznie
    /// rozpakowany wynik. Zapisów na nośnik jest przez to o połowę mniej,
    /// a rozpakowywanie nakłada się w czasie z pobieraniem kolejnych archiwów.
    work: Option<Arc<Dir>>,
    client: Arc<NuClient>,
    car: Arc<CarInfo>,
    firmware: Arc<FirmwareInfo>,
    concurrency: usize,
    retries: u8,
    keep_raw: bool,
    progress_tx: mpsc::Sender<ProgressMessage>,
}

impl Downloader {
    /// Pobieranie, w którym archiwa i wynik leżą w tym samym katalogu.
    pub fn new(
        directory: Dir,
        client: NuClient,
        car: CarInfo,
        firmware: FirmwareInfo,
        concurrency: usize,
        retries: u8,
        keep_raw: bool,
    ) -> (Self, mpsc::Receiver<ProgressMessage>) {
        Self::build(
            directory,
            None,
            client,
            car,
            firmware,
            concurrency,
            retries,
            keep_raw,
        )
    }

    /// Pobieranie z osobnym katalogiem roboczym na archiwa.
    ///
    /// Pliki niedzielone nie mają postaci archiwum — pobierają się wprost do
    /// `output`, bo pobrany plik jest już plikiem docelowym.
    #[allow(clippy::too_many_arguments)]
    pub fn new_split(
        output: Dir,
        work: Dir,
        client: NuClient,
        car: CarInfo,
        firmware: FirmwareInfo,
        concurrency: usize,
        retries: u8,
        keep_raw: bool,
    ) -> (Self, mpsc::Receiver<ProgressMessage>) {
        Self::build(
            output,
            Some(work),
            client,
            car,
            firmware,
            concurrency,
            retries,
            keep_raw,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        output: Dir,
        work: Option<Dir>,
        client: NuClient,
        car: CarInfo,
        firmware: FirmwareInfo,
        concurrency: usize,
        retries: u8,
        keep_raw: bool,
    ) -> (Self, mpsc::Receiver<ProgressMessage>) {
        let (progress_tx, progress_rx) = mpsc::channel(2 * concurrency);

        let result = Self {
            output: Arc::new(output),
            work: work.map(Arc::new),
            client: Arc::new(client),
            car: Arc::new(car),
            firmware: Arc::new(firmware),
            concurrency,
            retries,
            keep_raw,
            progress_tx,
        };

        (result, progress_rx)
    }

    /// Katalog, w którym lądują pobrane archiwa.
    fn work_dir(&self) -> &Arc<Dir> {
        self.work.as_ref().unwrap_or(&self.output)
    }

    /// Write version info file to [`CarInfo::id`]`.ver`.
    fn write_version_file(directory: &Dir, car: &CarInfo, firmware: &FirmwareInfo) -> Result<()> {
        let path = format!("{}.ver", car.id);
        let info = VersionInfo::new(car, firmware);

        directory
            .write(&path, info.to_string())
            .with_context(|| format!("Failed to write file: {path}"))
    }

    /// Otwiera podkatalog pliku. `Ok(None)` znaczy, że jeszcze nie istnieje.
    fn open_file_dir(base: &Dir, file_info: &FileInfo) -> Result<Option<Dir>> {
        let Some(name) = &file_info.directory else {
            return Ok(None);
        };

        match base.open_dir(name) {
            Ok(d) => Ok(Some(d)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("Failed to open directory: {name}")),
        }
    }

    /// Otwiera podkatalog pliku, zakładając, że istnieje.
    fn subdir_existing(base: &Arc<Dir>, file_info: &FileInfo) -> Result<Arc<Dir>> {
        let Some(name) = &file_info.directory else {
            return Ok(base.clone());
        };

        base.open_dir(name)
            .map(Arc::new)
            .with_context(|| format!("Failed to open directory: {name}"))
    }

    /// Otwiera podkatalog pliku, godząc się z tym, że może go nie być.
    fn subdir_optional(base: &Arc<Dir>, file_info: &FileInfo) -> Result<Option<Arc<Dir>>> {
        let Some(name) = &file_info.directory else {
            return Ok(Some(base.clone()));
        };

        match base.open_dir(name) {
            Ok(d) => Ok(Some(Arc::new(d))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("Failed to open directory: {name}")),
        }
    }

    /// Otwiera podkatalog pliku, tworząc go w razie potrzeby.
    fn subdir_created(base: &Arc<Dir>, file_info: &FileInfo) -> Result<Arc<Dir>> {
        let Some(name) = &file_info.directory else {
            return Ok(base.clone());
        };

        base.create_dir_all(name)
            .with_context(|| format!("Failed to create directory: {name}"))?;

        base.open_dir(name)
            .map(Arc::new)
            .with_context(|| format!("Failed to open directory: {name}"))
    }

    fn compute_initial_state(
        output_base: &Dir,
        work_base: &Dir,
        firmware: &FirmwareInfo,
        cancel_signal: &AtomicBool,
    ) -> Result<InitialState> {
        let mut dl_bytes = 0;
        let mut pp_bytes = 0;
        let mut dl_remain = vec![0u32; firmware.files.len()];
        let mut dl_tasks = VecDeque::new();
        let mut pp_tasks = VecDeque::new();

        for (f_i, file_info) in firmware.files.iter().enumerate() {
            check_cancel(cancel_signal)?;

            let remain = &mut dl_remain[f_i];

            // Plik wynikowy zawsze leży w katalogu docelowym. Brak podkatalogu
            // znaczy tyle, że nic z tego pliku jeszcze nie powstało.
            let owned_out = Self::open_file_dir(output_base, file_info)?;
            let out_dir = match (&file_info.directory, &owned_out) {
                (None, _) => Some(output_base),
                (Some(_), Some(d)) => Some(d),
                (Some(_), None) => None,
            };

            if let Some(out_dir) = out_dir
                && stat_if_exists(out_dir, Path::new(&file_info.name))?.is_some()
            {
                // Pobrane i przetworzone.
                dl_bytes += file_info.download_size();
                pp_bytes += file_info.size;

                // Zostaje posprzątać archiwa.
                if file_info.is_split() {
                    pp_tasks.push_back(PostProcessParams {
                        file_index: f_i,
                        clean_only: true,
                    });
                }

                continue;
            }

            // Archiwa dzielonych plików leżą w katalogu roboczym; pliki
            // niedzielone pobierają się wprost do katalogu docelowego, bo
            // pobrany plik jest już wynikiem.
            let raw_base = if file_info.is_split() {
                work_base
            } else {
                output_base
            };
            let owned_raw = Self::open_file_dir(raw_base, file_info)?;
            let raw_dir = match (&file_info.directory, &owned_raw) {
                (None, _) => Some(raw_base),
                (Some(_), Some(d)) => Some(d),
                (Some(_), None) => None,
            };

            let Some(raw_dir) = raw_dir else {
                // Nie ma jeszcze katalogu, więc nie ma też żadnego archiwum.
                for dl_i in 0..file_info.download_count() {
                    dl_tasks.push_back(DownloadParams {
                        file_index: f_i,
                        download_index: dl_i,
                        start_offset: 0,
                    });

                    *remain += 1;
                }
                continue;
            };

            for dl_i in 0..file_info.download_count() {
                check_cancel(cancel_signal)?;

                // Kompletne archiwum.
                let path = file_info.download_name(dl_i);
                if let Some(m) = stat_if_exists(raw_dir, Path::new(&path))? {
                    dl_bytes += m.len();
                    continue;
                }

                if !file_info.is_split() {
                    // Pobrane w całości, ale jeszcze niesprawdzone.
                    let verify_path = format!("{path}.{VERIFY_EXT}");
                    if let Some(m) = stat_if_exists(raw_dir, Path::new(&verify_path))? {
                        dl_bytes += m.len();
                        continue;
                    }
                }

                // Przerwane pobieranie.
                let download_path = format!("{path}.{DOWNLOAD_EXT}");
                let download_size = stat_if_exists(raw_dir, Path::new(&download_path))?
                    .map(|m| m.len())
                    .unwrap_or_default();

                dl_bytes += download_size;
                dl_tasks.push_back(DownloadParams {
                    file_index: f_i,
                    download_index: dl_i,
                    start_offset: download_size,
                });

                *remain += 1;
            }

            if *remain == 0 {
                pp_tasks.push_back(PostProcessParams {
                    file_index: f_i,
                    clean_only: false,
                });
            }
        }

        Ok(InitialState {
            dl_bytes,
            pp_bytes,
            dl_remain,
            dl_tasks,
            pp_tasks,
        })
    }

    /// Download a single raw file (eg. a split). The download begins at the
    /// current file offset of `file`. The file data and metadata will be synced
    /// to disk when complete.
    async fn download_raw_to_file(
        file: &mut File,
        client: Arc<NuClient>,
        firmware: Arc<FirmwareInfo>,
        file_index: usize,
        download_index: u32,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        let path = file_info.download_path(download_index);

        let start = file
            .stream_position()
            .await
            .context("Failed to get file position")?;
        debug!("[{path}] Downloading from offset: {start}");

        let mut stream = match client
            .download(&firmware, file_info, download_index, start)
            .await
        {
            Ok(s) => s,
            Err(client::Error::AlreadyComplete) => {
                debug!("[{path}] Download already complete");
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };

        let mut progress =
            ThrottledProgress::new(progress_tx, ProgressMessage::Download, THROTTLE_DELAY);

        while let Some(data) = stream.next().await {
            let data = data?;
            trace!("[{path}] Received {} bytes", data.len());

            file.write_all(&data)
                .await
                .with_context(|| format!("Failed to write {} bytes", data.len()))?;

            progress.update(data.len() as u64).await?;
        }

        progress.flush().await?;

        file.sync_all().await.context("Failed to sync file")?;

        Ok(())
    }

    /// Download a single raw file to `directory`. If the temp file for the
    /// download already exists, then the download is resumed. When complete,
    /// the temp file is renamed to the target file name for split files or with
    /// the [`VERIFY_EXT`] extension for unsplit files. Thus, this function is
    /// not idempotent.
    #[allow(clippy::too_many_arguments)]
    async fn download_raw(
        base_directory: Arc<Dir>,
        client: Arc<NuClient>,
        firmware: Arc<FirmwareInfo>,
        file_index: usize,
        download_index: u32,
        start: u64,
        retries: u8,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        let path = file_info.download_name(download_index);
        let download_path = format!("{path}.{DOWNLOAD_EXT}");

        let directory = if let Some(name) = &file_info.directory {
            task::spawn_blocking({
                let name = name.clone();

                move || {
                    base_directory
                        .create_dir_all(&name)
                        .with_context(|| format!("Failed to create directory: {name}"))?;

                    base_directory
                        .open_dir(&name)
                        .map(Arc::new)
                        .with_context(|| format!("Failed to open directory: {name}"))
                }
            })
            .await??
        } else {
            base_directory
        };

        let mut file = task::spawn_blocking({
            let directory = directory.clone();
            let download_path = download_path.clone();

            move || {
                directory.open_with(
                    &download_path,
                    OpenOptions::new().create(true).read(true).write(true),
                )
            }
        })
        .await?
        .map(|f| File::from_std(f.into_std()))
        .with_context(|| format!("Failed to open file: {download_path}"))?;

        file.seek(SeekFrom::Start(start))
            .await
            .with_context(|| format!("Failed to seek to {start}: {download_path}"))?;

        for attempt in 0..=retries {
            let ret = Self::download_raw_to_file(
                &mut file,
                client.clone(),
                firmware.clone(),
                file_index,
                download_index,
                progress_tx.clone(),
            )
            .await;

            match ret {
                Ok(()) => break,
                Err(e) if attempt == retries => {
                    return Err(e)
                        .with_context(|| format!("Failed to download to: {download_path}"));
                }
                Err(e) => {
                    warn!(
                        "[Attempt #{}/{}] Failed to download to: {download_path}: {e:#}",
                        attempt + 1,
                        u16::from(retries) + 1,
                    );
                    time::sleep(RETRY_DELAY).await;
                }
            }
        }

        drop(file);

        let rename_path = if file_info.is_split() {
            path
        } else {
            format!("{path}.{VERIFY_EXT}")
        };

        task::block_in_place(|| directory.rename(&download_path, &directory, &rename_path))
            .with_context(|| format!("Failed to move file: {download_path} -> {rename_path}"))?;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_task(
        base_directory: Arc<Dir>,
        client: Arc<NuClient>,
        firmware: Arc<FirmwareInfo>,
        file_index: usize,
        download_index: u32,
        start: u64,
        retries: u8,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> TaskResult {
        let result = Self::download_raw(
            base_directory,
            client,
            firmware,
            file_index,
            download_index,
            start,
            retries,
            progress_tx,
        )
        .await;
        TaskResult::Download((file_index, download_index, result))
    }

    fn verify(
        directory: &Dir,
        firmware: &FirmwareInfo,
        file_index: usize,
        progress_tx: mpsc::Sender<ProgressMessage>,
        cancel_signal: &AtomicBool,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        assert!(!file_info.is_split(), "#{file_index} is a split file");

        let path = file_info.download_name(0);
        let verify_path = format!("{path}.{VERIFY_EXT}");

        let mut file = directory
            .open(&verify_path)
            .with_context(|| format!("Failed to open file: {verify_path}"))?;

        let mut hasher = Hasher::new();
        let mut buf = [0u8; 8192];

        let mut progress =
            ThrottledProgress::new(progress_tx, ProgressMessage::PostProcess, THROTTLE_DELAY);

        loop {
            check_cancel(cancel_signal)?;

            let n = file
                .read(&mut buf)
                .with_context(|| format!("Failed to read file: {verify_path}"))?;
            if n == 0 {
                break;
            }

            hasher.update(&buf[..n]);

            progress.update_blocking(n as u64)?;
        }

        progress.flush_blocking()?;

        let digest = hasher.finalize();
        if digest != file_info.crc32 {
            bail!(
                "Expected CRC32 {:08X}, but have {digest:08X}: {}",
                file_info.crc32,
                file_info.path(),
            );
        }

        drop(file);

        directory
            .rename(&verify_path, directory, &file_info.name)
            .with_context(|| format!("Failed to move file: {verify_path} -> {}", file_info.name))?;

        Ok(())
    }

    /// Rozpakowuje archiwum z `work_dir` do pliku w `out_dir`.
    ///
    /// Oba katalogi mogą być tym samym katalogiem. Gdy nie są, plik tymczasowy
    /// powstaje po stronie `out_dir`, więc zmiana nazwy nie przekracza granicy
    /// systemu plików.
    fn extract(
        work_dir: &Arc<Dir>,
        out_dir: &Dir,
        firmware: &FirmwareInfo,
        file_index: usize,
        progress_tx: mpsc::Sender<ProgressMessage>,
        cancel_signal: &AtomicBool,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        assert!(file_info.is_split(), "#{file_index} is not a split file");

        // Split files use the ancient split zip mechanism from the DOS era and
        // there are basically no libraries or tools that support reading them.
        // Instead, we'll create a copy-on-write virtual file that presents them
        // as a single concatenated file and then fix the file offsets in memory
        // so that it looks like a regular zip.
        let opener = SubdirOpener {
            dir: work_dir.clone(),
            paths: (0..file_info.download_count())
                .map(|i| PathBuf::from(file_info.download_name(i)))
                .collect(),
        };
        let joined = JoinedFile::new(opener).context("Failed to add splits to joined view")?;

        let expected_size = file_info.download_size();
        let actual_size = joined.len();

        if actual_size != expected_size {
            bail!(
                "Expected pieces to total {expected_size} bytes, but have {actual_size} bytes: {}",
                file_info.path(),
            );
        }

        let split_ranges = joined.splits();
        let mut cow_file = MemoryCowFile::new(joined, 4096)?;
        split::fix_offsets(&mut cow_file, &split_ranges)
            .with_context(|| format!("Failed to fix split zip offsets: {}", file_info.path()))?;
        cow_file.rewind()?;

        check_cancel(cancel_signal)?;

        let mut buffer = vec![0u8; RECOMMENDED_BUFFER_SIZE];
        let zip = ZipArchive::from_seekable(cow_file, &mut buffer)?;
        let mut entries = zip.entries(&mut buffer);
        let mut entry_info = None;

        while let Some(cd_entry) = entries.next_entry().context("Failed to list zip entries")? {
            let path = cd_entry.file_path();
            let path = str::from_utf8(path.as_bytes())
                .with_context(|| format!("Non-UTF-8 zip entry path: {path:?}"))?;

            if path == file_info.name {
                entry_info = Some((
                    cd_entry.wayfinder(),
                    cd_entry.compression_method(),
                    cd_entry.crc32(),
                ));
            } else {
                bail!("Unexpected zip entry: {path:?}");
            }
        }

        let Some((wayfinder, compression_method, crc32)) = entry_info else {
            bail!("Missing zip entry: {}", file_info.name);
        };

        let entry = zip
            .get_entry(wayfinder)
            .with_context(|| format!("Failed to open zip entry: {}", file_info.name))?;

        // Only need to check the metadata field. ZipVerifier verifies the
        // actual digest after reading to EOF.
        if crc32 != file_info.crc32 {
            bail!(
                "Expected CRC32 {:08X}, but have {crc32:08X}: {}",
                file_info.crc32,
                file_info.name,
            );
        }

        let reader: Box<dyn Read> = match compression_method {
            CompressionMethod::STORE => Box::new(entry.reader()),
            CompressionMethod::DEFLATE => Box::new(DeflateDecoder::new(entry.reader())),
            c => bail!("Unsupported zip compression method: {c:?}"),
        };
        let mut reader = entry.verifying_reader(reader);

        let extract_path = format!("{}.{EXTRACT_EXT}", file_info.name);
        let mut file = out_dir
            .create(&extract_path)
            .with_context(|| format!("Failed to create file: {extract_path}"))?;
        let mut buf = [0u8; 8192];

        let mut progress =
            ThrottledProgress::new(progress_tx, ProgressMessage::PostProcess, THROTTLE_DELAY);

        loop {
            check_cancel(cancel_signal)?;

            let n = reader
                .read(&mut buf)
                .with_context(|| format!("Failed to read split files: {}", file_info.path()))?;
            if n == 0 {
                break;
            }

            file.write_all(&buf[..n])
                .with_context(|| format!("Failed to write data: {extract_path}"))?;

            progress.update_blocking(n as u64)?;
        }

        progress.flush_blocking()?;

        check_cancel(cancel_signal)?;

        file.sync_all()
            .with_context(|| format!("Failed to sync data: {extract_path}"))?;

        drop(file);

        out_dir
            .rename(&extract_path, out_dir, &file_info.name)
            .with_context(|| {
                format!("Failed to move file: {extract_path} -> {}", file_info.name)
            })?;

        Ok(())
    }

    fn clean(
        directory: &Dir,
        firmware: &FirmwareInfo,
        file_index: usize,
        keep_raw: bool,
        cancel_signal: &AtomicBool,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        assert!(file_info.is_split(), "#{file_index} is not a split file");

        if !keep_raw {
            for i in 0..file_info.download_count() {
                check_cancel(cancel_signal)?;

                let path = file_info.download_name(i);

                delete_if_exists(directory, Path::new(&path))?;
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn post_process(
        output_base: Arc<Dir>,
        work_base: Arc<Dir>,
        firmware: Arc<FirmwareInfo>,
        file_index: usize,
        keep_raw: bool,
        clean_only: bool,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> Result<()> {
        let cancel_on_drop = CancelOnDrop::new();
        let cancel_signal = cancel_on_drop.handle();

        task::spawn_blocking(move || {
            let file_info = &firmware.files[file_index];

            if file_info.is_split() {
                // Archiwa stoją tam, gdzie je pobrano. Przy samym sprzątaniu
                // może ich już nie być — wynik stoi w celu z poprzedniego
                // przebiegu, a katalog roboczy zdążył zniknąć. Nie ma wtedy
                // czego kasować i nie jest to błąd.
                let work_dir = if clean_only {
                    match Self::subdir_optional(&work_base, file_info)? {
                        Some(dir) => dir,
                        None => return Ok(()),
                    }
                } else {
                    Self::subdir_existing(&work_base, file_info)?
                };

                if !clean_only {
                    // Podkatalog po stronie celu może jeszcze nie istnieć,
                    // jeśli archiwa poszły gdzie indziej.
                    let out_dir = Self::subdir_created(&output_base, file_info)?;

                    Self::extract(
                        &work_dir,
                        &out_dir,
                        &firmware,
                        file_index,
                        progress_tx,
                        &cancel_signal,
                    )?;
                }

                Self::clean(&work_dir, &firmware, file_index, keep_raw, &cancel_signal)
            } else {
                // Plik niedzielony pobiera się wprost do celu.
                let out_dir = Self::subdir_created(&output_base, file_info)?;

                Self::verify(&out_dir, &firmware, file_index, progress_tx, &cancel_signal)
            }
        })
        .await??;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn post_process_task(
        output_base: Arc<Dir>,
        work_base: Arc<Dir>,
        firmware: Arc<FirmwareInfo>,
        file_index: usize,
        keep_raw: bool,
        clean_only: bool,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> TaskResult {
        let result = Self::post_process(
            output_base,
            work_base,
            firmware,
            file_index,
            keep_raw,
            clean_only,
            progress_tx,
        )
        .await;
        TaskResult::PostProcess((file_index, result))
    }

    pub async fn download(&self) -> Result<()> {
        // Write version info file. This is not cancellable because it's a
        // single write operation.
        task::spawn_blocking({
            let directory = self.output.clone();
            let car = self.car.clone();
            let firmware = self.firmware.clone();

            move || Self::write_version_file(&directory, &car, &firmware)
        })
        .await??;

        let mut state = {
            let cancel_on_drop = CancelOnDrop::new();
            let cancel_signal = cancel_on_drop.handle();

            let output = self.output.clone();
            let work = self.work_dir().clone();
            let firmware = self.firmware.clone();

            task::spawn_blocking(move || {
                Self::compute_initial_state(&output, &work, &firmware, &cancel_signal)
            })
            .await??
        };

        // Report initial progress.
        let dl_total = self.firmware.files.iter().map(|f| f.download_size()).sum();
        // The server-provided FirmwareInfo::size is frequently 0, so compute it
        // from the individual files instead.
        let pp_total = self.firmware.files.iter().map(|f| f.size).sum();

        self.progress_tx
            .send(ProgressMessage::TotalDownload(dl_total))
            .await?;
        self.progress_tx
            .send(ProgressMessage::TotalPostProcess(pp_total))
            .await?;
        self.progress_tx
            .send(ProgressMessage::Download(state.dl_bytes))
            .await?;
        self.progress_tx
            .send(ProgressMessage::PostProcess(state.pp_bytes))
            .await?;

        let mut tasks = JoinSet::new();
        let mut dl_running = 0;
        let mut pp_running = 0;

        loop {
            while dl_running < self.concurrency {
                let Some(params) = state.dl_tasks.pop_front() else {
                    break;
                };

                debug!(
                    "[Download#{}:{}] Task starting",
                    params.file_index, params.download_index,
                );
                dl_running += 1;

                // Archiwum dzielonego pliku idzie do katalogu roboczego;
                // niedzielony plik jest już wynikiem, więc ląduje w celu.
                let base = if self.firmware.files[params.file_index].is_split() {
                    self.work_dir().clone()
                } else {
                    self.output.clone()
                };

                tasks.spawn(Self::download_task(
                    base,
                    self.client.clone(),
                    self.firmware.clone(),
                    params.file_index,
                    params.download_index,
                    params.start_offset,
                    self.retries,
                    self.progress_tx.clone(),
                ));
            }

            while pp_running < self.concurrency {
                let Some(params) = state.pp_tasks.pop_front() else {
                    break;
                };

                debug!("[PostProcess#{}] Task starting", params.file_index);
                pp_running += 1;
                tasks.spawn(Self::post_process_task(
                    self.output.clone(),
                    self.work_dir().clone(),
                    self.firmware.clone(),
                    params.file_index,
                    self.keep_raw,
                    params.clean_only,
                    self.progress_tx.clone(),
                ));
            }

            let task_result = match tasks.join_next().await {
                // All tasks exited.
                None => break,
                // Task panicked or cancelled.
                Some(Err(e)) => return Err(e).context("Unexpected panic in task"),
                // Task completed.
                Some(Ok(result)) => result,
            };

            match task_result {
                TaskResult::Download((f_i, dl_i, result)) => {
                    debug!("[Download#{f_i}:{dl_i}] Task completed");
                    dl_running -= 1;
                    result?;

                    state.dl_remain[f_i] -= 1;

                    // Begin post-processing if there's nothing left to download
                    // for this output file.
                    if state.dl_remain[f_i] == 0 {
                        debug!("[Download#{f_i}:{dl_i}] Queuing post-processing task");
                        state.pp_tasks.push_back(PostProcessParams {
                            file_index: f_i,
                            clean_only: false,
                        });
                    }
                }
                TaskResult::PostProcess((f_i, result)) => {
                    debug!("[PostProcess#{f_i}] Task completed");
                    pp_running -= 1;
                    result?;
                }
            }
        }

        Ok(())
    }
}
