// SPDX-FileCopyrightText: 2024-2026 Andrew Gunnerson
// SPDX-License-Identifier: GPL-3.0-only

use std::{
    collections::VecDeque,
    io::{self, BufRead, BufReader, Read, SeekFrom, Write},
    path::Path,
    sync::{Arc, Condvar, Mutex, MutexGuard, atomic::AtomicBool},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use cap_std::fs::{Dir, Metadata, OpenOptions};
use crc32fast::Hasher;
use flate2::bufread::DeflateDecoder;
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::mpsc,
    task::{self, JoinSet},
    time,
};
use tokio_stream::StreamExt;
use tracing::{debug, trace, warn};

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
    /// More are added as downloads complete: for a split file as soon as its
    /// first part is on disk, for an unsplit file once it is complete.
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

/// Co ile sprawdzać anulowanie, czekając na kolejną część archiwum.
const PART_WAIT_POLL: Duration = Duration::from_millis(250);

/// Bufor odczytu części i zapisu wyniku. Duże kawałki, bo wynik ląduje
/// zwykle na wolnym nośniku USB.
const EXTRACT_BUFFER_SIZE: usize = 1024 * 1024;

/// Znacznik na początku pierwszej części archiwum dzielonego. Ma tę samą
/// wartość co opcjonalny deskryptor danych.
const MAGIC_SPLIT: [u8; 4] = *b"PK\x07\x08";
const MAGIC_LOCAL: [u8; 4] = *b"PK\x03\x04";
const MAGIC_CD: [u8; 4] = *b"PK\x01\x02";

const ZIP_FLAG_ENCRYPTED: u16 = 1 << 0;
const ZIP_FLAG_DATA_DESCRIPTOR: u16 = 1 << 3;
const ZIP_METHOD_STORE: u16 = 0;
const ZIP_METHOD_DEFLATE: u16 = 8;

/// Które części archiwów leżą już w całości na dysku.
///
/// Rozpakowywanie czyta części po kolei i czeka tu na następną, zamiast
/// czekać na komplet. Część jest gotowa dopiero po zmianie nazwy z
/// [`DOWNLOAD_EXT`], a ta następuje po `sync_all`.
struct PartsReady {
    ready: Mutex<Vec<Vec<bool>>>,
    changed: Condvar,
}

impl PartsReady {
    fn new(firmware: &FirmwareInfo) -> Self {
        Self::with_counts(firmware.files.iter().map(|f| f.download_count() as usize))
    }

    fn with_counts(counts: impl IntoIterator<Item = usize>) -> Self {
        let ready = counts.into_iter().map(|n| vec![false; n]).collect();

        Self {
            ready: Mutex::new(ready),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Vec<bool>>> {
        self.ready.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn mark(&self, file_index: usize, part: u32) {
        self.lock()[file_index][part as usize] = true;
        self.changed.notify_all();
    }

    fn is_ready(&self, file_index: usize, part: u32) -> bool {
        self.lock()[file_index][part as usize]
    }

    /// Czeka, aż `check` zwróci prawdę. Przerywa się przy anulowaniu.
    fn wait_until(
        &self,
        cancel_signal: &AtomicBool,
        mut check: impl FnMut(&[Vec<bool>]) -> bool,
    ) -> io::Result<()> {
        let mut ready = self.lock();

        loop {
            if check(&ready) {
                return Ok(());
            }

            check_cancel(cancel_signal)?;

            ready = self
                .changed
                .wait_timeout(ready, PART_WAIT_POLL)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    fn wait(&self, file_index: usize, part: u32, cancel_signal: &AtomicBool) -> io::Result<()> {
        self.wait_until(cancel_signal, |r| r[file_index][part as usize])
    }

    fn wait_all(&self, file_index: usize, cancel_signal: &AtomicBool) -> io::Result<()> {
        self.wait_until(cancel_signal, |r| r[file_index].iter().all(|&p| p))
    }
}

/// Części archiwum dzielonego czytane jako jeden ciąg bajtów.
///
/// Archiwa Hyundaia i Kii to dzielone ZIP-y z czasów DOS-a z jednym plikiem
/// w środku: znacznik części, nagłówek lokalny, a potem dane biegną bez
/// przerw przez kolejne części aż do katalogu centralnego w ostatniej.
/// Do rozpakowania wystarczy więc czytać części po kolei — kolejną otwieramy,
/// gdy tylko się dopobierze, i nie trzeba czekać na resztę.
struct PartReader<'a> {
    dir: &'a Dir,
    names: Vec<String>,
    file_index: usize,
    parts: &'a PartsReady,
    cancel_signal: &'a AtomicBool,
    /// Część otwarta albo następna do otwarcia.
    index: usize,
    current: Option<cap_std::fs::File>,
}

impl Read for PartReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            check_cancel(self.cancel_signal)?;

            if let Some(file) = &mut self.current {
                let n = file.read(buf)?;
                if n > 0 || buf.is_empty() {
                    return Ok(n);
                }

                self.current = None;
                self.index += 1;
                continue;
            }

            let Some(name) = self.names.get(self.index) else {
                return Ok(0);
            };

            self.parts
                .wait(self.file_index, self.index as u32, self.cancel_signal)?;

            let file = self
                .dir
                .open(name)
                .map_err(|e| io::Error::new(e.kind(), format!("Failed to open {name}: {e}")))?;

            trace!("[PostProcess#{}] Reading part: {name}", self.file_index);
            self.current = Some(file);
        }
    }
}

/// Pola nagłówka lokalnego, których potrzebuje rozpakowanie.
#[derive(Debug)]
struct LocalHeader {
    flags: u16,
    method: u16,
    crc32: u32,
    name: Vec<u8>,
}

impl LocalHeader {
    /// Czyta nagłówek z początku archiwum, pomijając znacznik części.
    fn read(reader: &mut impl Read) -> Result<Self> {
        let mut magic = [0u8; 4];
        reader.read_exact(&mut magic)?;

        if magic == MAGIC_SPLIT {
            reader.read_exact(&mut magic)?;
        }
        if magic != MAGIC_LOCAL {
            bail!("Invalid zip local header magic: {magic:02x?}");
        }

        let mut fixed = [0u8; 26];
        reader.read_exact(&mut fixed)?;

        let u16_at = |i: usize| u16::from_le_bytes([fixed[i], fixed[i + 1]]);
        let flags = u16_at(2);
        let method = u16_at(4);
        let crc32 = u32::from_le_bytes(fixed[10..14].try_into().unwrap());
        let name_len = u16_at(22);
        let extra_len = u16_at(24);

        let mut name = vec![0u8; name_len.into()];
        reader.read_exact(&mut name)?;

        // Pole dodatkowe (np. zip64) nie jest potrzebne: rozmiar wyniku
        // podaje serwer, a koniec strumienia DEFLATE wyznacza sam strumień.
        io::copy(&mut reader.take(extra_len.into()), &mut io::sink())?;

        Ok(Self {
            flags,
            method,
            crc32,
            name,
        })
    }
}

/// Dane pliku z archiwum. Po przeczytaniu do końca oddaje czytnik
/// ustawiony tuż za danymi.
enum EntryData<R: BufRead> {
    Stored(io::Take<R>),
    Deflated(DeflateDecoder<R>),
}

impl<R: BufRead> EntryData<R> {
    fn into_inner(self) -> R {
        match self {
            Self::Stored(r) => r.into_inner(),
            Self::Deflated(r) => r.into_inner(),
        }
    }
}

impl<R: BufRead> Read for EntryData<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Stored(r) => r.read(buf),
            Self::Deflated(r) => r.read(buf),
        }
    }
}

/// Rozpakowuje jedyny plik archiwum z `reader` do `out_dir/name`.
///
/// Wynik powstaje najpierw z rozszerzeniem [`EXTRACT_EXT`] i dostaje
/// docelową nazwę dopiero po sprawdzeniu rozmiaru i CRC32 z serwera.
fn unpack(
    reader: impl Read,
    out_dir: &Dir,
    name: &str,
    size: u64,
    crc32: u32,
    progress_tx: mpsc::Sender<ProgressMessage>,
    cancel_signal: &AtomicBool,
) -> Result<()> {
    let mut reader = BufReader::with_capacity(EXTRACT_BUFFER_SIZE, reader);

    let header = LocalHeader::read(&mut reader)
        .with_context(|| format!("Failed to read zip local header: {name}"))?;

    if header.name != name.as_bytes() {
        bail!(
            "Unexpected zip entry: {:?}",
            String::from_utf8_lossy(&header.name)
        );
    }
    if header.flags & ZIP_FLAG_ENCRYPTED != 0 {
        bail!("Encrypted zip entry: {name}");
    }
    // Bez deskryptora danych suma stoi w nagłówku — niezgodna znaczy, że
    // archiwum nie jest tym, co opisuje serwer.
    if header.flags & ZIP_FLAG_DATA_DESCRIPTOR == 0 && header.crc32 != crc32 {
        bail!(
            "Expected CRC32 {crc32:08X}, but have {:08X}: {name}",
            header.crc32,
        );
    }

    let mut data = match header.method {
        // Przy STORE z deskryptorem danych nagłówek nie zna rozmiaru, ale
        // dane to sam wynik, więc wystarczy rozmiar z serwera.
        ZIP_METHOD_STORE => EntryData::Stored(reader.take(size)),
        ZIP_METHOD_DEFLATE => EntryData::Deflated(DeflateDecoder::new(reader)),
        m => bail!("Unsupported zip compression method {m}: {name}"),
    };

    let extract_path = format!("{name}.{EXTRACT_EXT}");
    let mut file = out_dir
        .create(&extract_path)
        .with_context(|| format!("Failed to create file: {extract_path}"))?;

    let mut hasher = Hasher::new();
    let mut written = 0u64;
    let mut buf = vec![0u8; EXTRACT_BUFFER_SIZE];

    let mut progress =
        ThrottledProgress::new(progress_tx, ProgressMessage::PostProcess, THROTTLE_DELAY);

    loop {
        check_cancel(cancel_signal)?;

        let n = data
            .read(&mut buf)
            .with_context(|| format!("Failed to read split files: {name}"))?;
        if n == 0 {
            break;
        }

        hasher.update(&buf[..n]);
        written += n as u64;

        file.write_all(&buf[..n])
            .with_context(|| format!("Failed to write data: {extract_path}"))?;

        progress.update_blocking(n as u64)?;
    }

    progress.flush_blocking()?;

    if written != size {
        bail!("Expected {size} bytes, but extracted {written} bytes: {name}");
    }

    let digest = hasher.finalize();
    if digest != crc32 {
        bail!("Expected CRC32 {crc32:08X}, but have {digest:08X}: {name}");
    }

    // Za danymi musi być deskryptor albo katalog centralny. Kolejny
    // nagłówek lokalny znaczyłby drugi plik w archiwum.
    // Deskryptor bywa też bez sygnatury — zaczyna się wtedy od samej sumy.
    let mut next = [0u8; 4];
    data.into_inner()
        .read_exact(&mut next)
        .with_context(|| format!("Archive ends right after the data: {name}"))?;

    let unsigned_descriptor =
        header.flags & ZIP_FLAG_DATA_DESCRIPTOR != 0 && next == crc32.to_le_bytes();

    if next == MAGIC_LOCAL {
        bail!("Unexpected second zip entry after: {name}");
    } else if next != MAGIC_CD && next != MAGIC_SPLIT && !unsigned_descriptor {
        bail!("Unexpected data after zip entry {name}: {next:02x?}");
    }

    check_cancel(cancel_signal)?;

    file.sync_all()
        .with_context(|| format!("Failed to sync data: {extract_path}"))?;

    drop(file);

    out_dir
        .rename(&extract_path, out_dir, name)
        .with_context(|| format!("Failed to move file: {extract_path} -> {name}"))?;

    Ok(())
}

pub struct Downloader {
    /// Katalog, w którym ma wylądować gotowe oprogramowanie.
    output: Arc<Dir>,
    /// Katalog na pobrane archiwa. `None` znaczy „ten sam co wynik”.
    ///
    /// Rozdzielenie ich ma sens, gdy celem jest wolny nośnik wymienny:
    /// archiwa lądują wtedy na szybkim dysku, a na nośnik trafia wyłącznie
    /// rozpakowany wynik. Zapisów na nośnik jest przez to o połowę mniej.
    /// Rozpakowywanie i tak biegnie równolegle z pobieraniem: każda część
    /// archiwum trafia do wyniku zaraz po tym, jak się dopobierze.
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
        parts: &PartsReady,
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
                    if file_info.is_split() {
                        parts.mark(f_i, dl_i);
                    }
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

            // Archiwum dzielone rozpakowuje się od pierwszej części, nie
            // czekając na resztę. Plik niedzielony sprawdza się w całości.
            let ready = if file_info.is_split() {
                parts.is_ready(f_i, 0)
            } else {
                *remain == 0
            };

            if ready {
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

    /// Rozpakowuje archiwum z `work_dir` do pliku w `out_dir`, czytając
    /// kolejne części, gdy tylko się dopobiorą.
    ///
    /// Oba katalogi mogą być tym samym katalogiem. Gdy nie są, plik tymczasowy
    /// powstaje po stronie `out_dir`, więc zmiana nazwy nie przekracza granicy
    /// systemu plików.
    fn extract(
        work_dir: &Dir,
        out_dir: &Dir,
        firmware: &FirmwareInfo,
        file_index: usize,
        parts: &PartsReady,
        progress_tx: mpsc::Sender<ProgressMessage>,
        cancel_signal: &AtomicBool,
    ) -> Result<()> {
        let file_info = &firmware.files[file_index];
        assert!(file_info.is_split(), "#{file_index} is not a split file");

        let reader = PartReader {
            dir: work_dir,
            names: (0..file_info.download_count())
                .map(|i| file_info.download_name(i))
                .collect(),
            file_index,
            parts,
            cancel_signal,
            index: 0,
            current: None,
        };

        unpack(
            reader,
            out_dir,
            &file_info.name,
            file_info.size,
            file_info.crc32,
            progress_tx,
            cancel_signal,
        )
        .with_context(|| format!("Failed to extract: {}", file_info.path()))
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
        parts: Arc<PartsReady>,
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
                        &parts,
                        progress_tx,
                        &cancel_signal,
                    )?;

                    // Dane mogą się skończyć przed ostatnią częścią (sam
                    // katalog centralny), a ta może się jeszcze pobierać.
                    // Kasować wolno dopiero komplet.
                    parts.wait_all(file_index, &cancel_signal)?;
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
        parts: Arc<PartsReady>,
        progress_tx: mpsc::Sender<ProgressMessage>,
    ) -> TaskResult {
        let result = Self::post_process(
            output_base,
            work_base,
            firmware,
            file_index,
            keep_raw,
            clean_only,
            parts,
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

        let parts = Arc::new(PartsReady::new(&self.firmware));

        let mut state = {
            let cancel_on_drop = CancelOnDrop::new();
            let cancel_signal = cancel_on_drop.handle();

            let output = self.output.clone();
            let work = self.work_dir().clone();
            let firmware = self.firmware.clone();
            let parts = parts.clone();

            task::spawn_blocking(move || {
                Self::compute_initial_state(&output, &work, &firmware, &parts, &cancel_signal)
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
                    parts.clone(),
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

                    // Archiwum dzielone zaczyna się rozpakowywać razem z
                    // pierwszą częścią, a o kolejnych dowiaduje się z `parts`.
                    // Plik niedzielony czeka na komplet.
                    let begin = if self.firmware.files[f_i].is_split() {
                        parts.mark(f_i, dl_i);
                        dl_i == 0
                    } else {
                        state.dl_remain[f_i] == 0
                    };

                    if begin {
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

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicBool, Ordering},
        thread,
    };

    use cap_std::ambient_authority;
    use flate2::{Compression, write::DeflateEncoder};

    use super::*;

    const NAME: &str = "MAP.enc";

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> (Self, Dir) {
            let path = std::env::temp_dir().join(format!("nudl-{}-{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            let dir = Dir::open_ambient_dir(&path, ambient_authority()).unwrap();
            (Self(path), dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Dane, które nie są samymi zerami, ale dobrze się kompresują.
    fn sample(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| ((i / 7) % 251) as u8 ^ (i % 3) as u8)
            .collect()
    }

    /// Archiwum dzielone w kształcie tych z serwera: znacznik części,
    /// nagłówek lokalny, dane, katalog centralny, EOCD.
    fn archive(data: &[u8], method: u16, crc_in_header: u32, second_entry: bool) -> Vec<u8> {
        let payload = match method {
            ZIP_METHOD_STORE => data.to_vec(),
            ZIP_METHOD_DEFLATE => {
                let mut e = DeflateEncoder::new(Vec::new(), Compression::fast());
                e.write_all(data).unwrap();
                e.finish().unwrap()
            }
            _ => unreachable!(),
        };

        let local = |out: &mut Vec<u8>| {
            out.extend_from_slice(&MAGIC_LOCAL);
            out.extend_from_slice(&20u16.to_le_bytes());
            out.extend_from_slice(&0x0800u16.to_le_bytes());
            out.extend_from_slice(&method.to_le_bytes());
            out.extend_from_slice(&[0; 4]);
            out.extend_from_slice(&crc_in_header.to_le_bytes());
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.extend_from_slice(&(data.len() as u32).to_le_bytes());
            out.extend_from_slice(&(NAME.len() as u16).to_le_bytes());
            out.extend_from_slice(&4u16.to_le_bytes());
            out.extend_from_slice(NAME.as_bytes());
            out.extend_from_slice(&[0xaa; 4]);
        };

        let mut out = MAGIC_SPLIT.to_vec();
        local(&mut out);
        out.extend_from_slice(&payload);
        if second_entry {
            local(&mut out);
            out.extend_from_slice(&payload);
        }
        out.extend_from_slice(&MAGIC_CD);
        out.extend_from_slice(&[0; 42]);
        out.extend_from_slice(NAME.as_bytes());
        out.extend_from_slice(b"PK\x05\x06");
        out.extend_from_slice(&[0; 18]);
        out
    }

    fn write_parts(dir: &Dir, bytes: &[u8], part_size: usize) -> Vec<String> {
        bytes
            .chunks(part_size)
            .enumerate()
            .map(|(i, chunk)| {
                let name = format!("part.z{:02}", i + 1);
                dir.write(&name, chunk).unwrap();
                name
            })
            .collect()
    }

    fn progress() -> mpsc::Sender<ProgressMessage> {
        let (tx, mut rx) = mpsc::channel(16);
        thread::spawn(move || while rx.blocking_recv().is_some() {});
        tx
    }

    fn run(
        dir: &Dir,
        names: Vec<String>,
        parts: &PartsReady,
        data: &[u8],
        crc32: u32,
        cancel: &AtomicBool,
    ) -> Result<()> {
        let reader = PartReader {
            dir,
            names,
            file_index: 0,
            parts,
            cancel_signal: cancel,
            index: 0,
            current: None,
        };
        unpack(
            reader,
            dir,
            NAME,
            data.len() as u64,
            crc32,
            progress(),
            cancel,
        )
    }

    fn check(method: u16) {
        let (_tmp, dir) = TempDir::new(&format!("method{method}"));
        let data = sample(3_000_000);
        let crc = crc32fast::hash(&data);
        let names = write_parts(&dir, &archive(&data, method, crc, false), 100_000);
        let parts = PartsReady::with_counts([names.len()]);
        for i in 0..names.len() {
            parts.mark(0, i as u32);
        }

        run(&dir, names, &parts, &data, crc, &AtomicBool::new(false)).unwrap();

        assert_eq!(dir.read(NAME).unwrap(), data);
        assert!(!dir.exists(format!("{NAME}.{EXTRACT_EXT}")));
    }

    #[test]
    fn unpack_deflate() {
        check(ZIP_METHOD_DEFLATE);
    }

    #[test]
    fn unpack_store() {
        check(ZIP_METHOD_STORE);
    }

    /// Części dochodzą po kolei, a rozpakowywanie idzie za nimi.
    #[test]
    fn unpack_while_parts_arrive() {
        let (_tmp, dir) = TempDir::new("arrive");
        let data = sample(2_000_000);
        let crc = crc32fast::hash(&data);
        let bytes = archive(&data, ZIP_METHOD_DEFLATE, crc, false);
        let staging = TempDir::new("arrive-src");
        let names = write_parts(&staging.1, &bytes, 50_000);
        let parts = PartsReady::with_counts([names.len()]);
        let cancel = AtomicBool::new(false);

        thread::scope(|s| {
            s.spawn(|| {
                // Nie po kolei: każda para w odwrotnej kolejności.
                let mut order: Vec<usize> = (0..names.len()).collect();
                for pair in order.chunks_mut(2) {
                    pair.reverse();
                }
                for i in order {
                    thread::sleep(Duration::from_millis(2));
                    let n = &names[i];
                    dir.write(n, staging.1.read(n).unwrap()).unwrap();
                    parts.mark(0, i as u32);
                }
            });

            run(&dir, names.clone(), &parts, &data, crc, &cancel).unwrap();
        });

        assert_eq!(dir.read(NAME).unwrap(), data);
    }

    #[test]
    fn unpack_rejects_bad_crc() {
        let (_tmp, dir) = TempDir::new("crc");
        let data = sample(500_000);
        let crc = crc32fast::hash(&data);
        // Nagłówek zgodny z serwerem, ale dane uszkodzone w środku.
        let mut bytes = archive(&data, ZIP_METHOD_STORE, crc, false);
        bytes[200_000] ^= 0xff;
        let names = write_parts(&dir, &bytes, 100_000);
        let parts = PartsReady::with_counts([names.len()]);
        for i in 0..names.len() {
            parts.mark(0, i as u32);
        }

        let e = run(&dir, names, &parts, &data, crc, &AtomicBool::new(false)).unwrap_err();
        assert!(format!("{e:#}").contains("Expected CRC32"), "{e:#}");
        assert!(!dir.exists(NAME));
    }

    #[test]
    fn unpack_rejects_second_entry() {
        let (_tmp, dir) = TempDir::new("second");
        let data = sample(100_000);
        let crc = crc32fast::hash(&data);
        let names = write_parts(&dir, &archive(&data, ZIP_METHOD_DEFLATE, crc, true), 30_000);
        let parts = PartsReady::with_counts([names.len()]);
        for i in 0..names.len() {
            parts.mark(0, i as u32);
        }

        let e = run(&dir, names, &parts, &data, crc, &AtomicBool::new(false)).unwrap_err();
        assert!(format!("{e:#}").contains("second zip entry"), "{e:#}");
        assert!(!dir.exists(NAME));
    }

    /// Anulowanie przerywa czekanie na część, która nie nadchodzi.
    #[test]
    fn unpack_cancel_while_waiting() {
        let (_tmp, dir) = TempDir::new("cancel");
        let data = sample(500_000);
        let crc = crc32fast::hash(&data);
        let names = write_parts(&dir, &archive(&data, ZIP_METHOD_STORE, crc, false), 100_000);
        let parts = PartsReady::with_counts([names.len()]);
        parts.mark(0, 0);
        let cancel = AtomicBool::new(false);

        thread::scope(|s| {
            s.spawn(|| {
                thread::sleep(Duration::from_millis(300));
                cancel.store(true, Ordering::SeqCst);
            });

            let e = run(&dir, names, &parts, &data, crc, &cancel).unwrap_err();
            assert!(format!("{e:#}").contains("cancel"), "{e:#}");
        });

        assert!(!dir.exists(NAME));
    }
}
