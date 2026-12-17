use {
    crate::five8::{pubkey_decode, signature_decode},
    base64::{Engine, engine::general_purpose::STANDARD as base64_engine},
    human_size::Size,
    regex::Regex,
    rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    serde::{
        Deserialize,
        de::{self, DeserializeOwned, Deserializer},
    },
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        collections::HashSet,
        fmt::Display,
        fs, io,
        path::{Path, PathBuf},
        str::FromStr,
        sync::atomic::{AtomicU64, Ordering},
    },
    thiserror::Error,
};

#[derive(Debug, Error)]
pub enum ConfigLoadError {
    #[error("failed to read config: {0}")]
    Read(#[from] io::Error),
    #[error("failed to parse YAML: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("failed to parse TOML: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("failed to parse JSON: {0}")]
    Json(#[from] json5::Error),
}

pub fn load_from_file_sync<P, C>(file: P) -> Result<C, ConfigLoadError>
where
    P: AsRef<Path>,
    C: DeserializeOwned,
{
    let config = fs::read_to_string(&file)?;
    parse_config(file.as_ref(), &config)
}

pub async fn load_from_file<P, C>(file: P) -> Result<C, ConfigLoadError>
where
    P: AsRef<Path>,
    C: DeserializeOwned,
{
    let config = tokio::fs::read_to_string(&file).await?;
    parse_config(file.as_ref(), &config)
}

fn parse_config<C>(file: &Path, config: &str) -> Result<C, ConfigLoadError>
where
    C: DeserializeOwned,
{
    match file.extension().and_then(|e| e.to_str()) {
        Some("yml") | Some("yaml") => serde_yaml::from_str(config).map_err(Into::into),
        Some("toml") => toml::from_str(config).map_err(Into::into),
        _ => json5::from_str(config).map_err(Into::into),
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(try_from = "ConfigTokioFields")]
pub struct ConfigTokio {
    /// Number of worker threads in Tokio runtime
    pub worker_threads: Option<usize>,
    /// Threads affinity
    pub affinity: Option<Vec<usize>>,
    pub affinity_absolute: Option<Vec<usize>>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct ConfigTokioFields {
    worker_threads: Option<usize>,
    affinity: Option<String>,
    affinity_absolute: Option<String>,
}

impl TryFrom<ConfigTokioFields> for ConfigTokio {
    type Error = String;

    fn try_from(fields: ConfigTokioFields) -> Result<Self, Self::Error> {
        if fields.affinity.is_some() && fields.affinity_absolute.is_some() {
            return Err("affinity and affinity_absolute are mutually exclusive".to_owned());
        }
        Ok(Self {
            worker_threads: fields.worker_threads,
            affinity: fields.affinity.as_deref().map(parse_taskset).transpose()?,
            affinity_absolute: fields
                .affinity_absolute
                .as_deref()
                .map(parse_absolute_taskset)
                .transpose()?,
        })
    }
}

impl ConfigTokio {
    pub fn build_runtime<T>(self, thread_name_prefix: T) -> io::Result<tokio::runtime::Runtime>
    where
        T: AsRef<str> + Send + Sync + 'static,
    {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        if let Some(worker_threads) = self.worker_threads {
            builder.worker_threads(worker_threads);
        }
        if let Some(cpus) = self.affinity_absolute {
            if self.affinity.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "affinity and affinity_absolute are mutually exclusive",
                ));
            }
            let probe_cpus = cpus.clone();
            std::thread::Builder::new()
                .spawn(move || set_absolute_affinity(&probe_cpus))?
                .join()
                .map_err(|_| io::Error::other("absolute CPU affinity probe panicked"))??;
            builder.on_thread_start(move || {
                set_absolute_affinity(&cpus).expect("failed to set absolute worker affinity")
            });
        } else if let Some(cpus) = self.affinity {
            builder.on_thread_start(move || {
                affinity_linux::set_thread_affinity(cpus.iter().copied())
                    .expect("failed to set affinity")
            });
        }
        builder
            .thread_name_fn(move || {
                static ATOMIC_ID: AtomicU64 = AtomicU64::new(0);
                let id = ATOMIC_ID.fetch_add(1, Ordering::Relaxed);
                format!("{}{id:02}", thread_name_prefix.as_ref())
            })
            .enable_all()
            .build()
    }
}

const ABSOLUTE_CPU_LIMIT: usize = 1024;

fn set_absolute_affinity(cpus: &[usize]) -> io::Result<()> {
    if !cfg!(target_os = "linux") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "absolute CPU affinity requires Linux",
        ));
    }
    if cpus.is_empty() || cpus.iter().any(|&cpu| cpu >= ABSOLUTE_CPU_LIMIT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid CPU mask",
        ));
    }
    affinity_linux::set_thread_affinity(cpus.iter().copied())
        .map_err(|error| io::Error::other(error.to_string()))?;
    let actual = affinity_linux::get_thread_affinity()
        .map_err(|error| io::Error::other(error.to_string()))?;
    if actual.is_none_or(|actual| {
        actual.len() != cpus.len() || !cpus.iter().all(|cpu| actual.contains(cpu))
    }) {
        return Err(io::Error::other(format!(
            "kernel did not apply the complete absolute CPU mask {cpus:?}"
        )));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ValueNumStr<'a, T> {
    Num(T),
    Str(&'a str),
}

impl<T> ValueNumStr<'_, T>
where
    T: FromStr,
    <T as FromStr>::Err: Display,
{
    fn parse(self) -> Result<T, String> {
        match self {
            Self::Num(value) => Ok(value),
            Self::Str(value) => value
                .replace('_', "")
                .parse::<T>()
                .map_err(|x| x.to_string()),
        }
    }
}

pub fn deserialize_num_str<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + FromStr,
    <T as FromStr>::Err: Display,
{
    ValueNumStr::deserialize(deserializer)?
        .parse()
        .map_err(de::Error::custom)
}

pub fn deserialize_maybe_num_str<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + FromStr,
    <T as FromStr>::Err: Display,
{
    match Option::<ValueNumStr<T>>::deserialize(deserializer)? {
        Some(value) => Ok(Some(value.parse().map_err(de::Error::custom)?)),
        None => Ok(None),
    }
}

pub fn deserialize_humansize<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let size: &str = Deserialize::deserialize(deserializer)?;

    Size::from_str(size)
        .map(|size| size.to_bytes())
        .map_err(|error| de::Error::custom(format!("failed to parse size {size:?}: {error}")))
}

pub fn deserialize_humansize_usize<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_humansize(deserializer)?
        .try_into()
        .map_err(|_| de::Error::custom("size value exceeds usize maximum"))
}

#[derive(Debug, Error)]
enum DecodeXTokenError {
    #[error(transparent)]
    Base64(#[from] base64::DecodeError),
    #[error(transparent)]
    Base58(#[from] bs58::decode::Error),
}

fn decode_x_token(x_token: &str) -> Result<Vec<u8>, DecodeXTokenError> {
    Ok(match &x_token[0..7] {
        "base64:" => base64_engine.decode(x_token)?,
        "base58:" => bs58::decode(x_token).into_vec()?,
        _ => x_token.as_bytes().to_vec(),
    })
}

pub fn deserialize_maybe_x_token<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    let x_token: Option<&str> = Deserialize::deserialize(deserializer)?;
    x_token
        .map(|x_token| decode_x_token(x_token).map_err(de::Error::custom))
        .transpose()
}

pub fn deserialize_x_tokens_set<'de, D>(deserializer: D) -> Result<HashSet<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    Vec::<&str>::deserialize(deserializer).and_then(|vec| {
        vec.into_iter()
            .map(|x_token| decode_x_token(x_token).map_err(de::Error::custom))
            .collect::<Result<_, _>>()
    })
}

pub fn deserialize_pubkey_set<'de, D>(deserializer: D) -> Result<HashSet<Pubkey>, D::Error>
where
    D: Deserializer<'de>,
{
    Vec::<&str>::deserialize(deserializer)?
        .into_iter()
        .map(|value| {
            pubkey_decode(value)
                .map_err(|error| de::Error::custom(format!("Invalid pubkey: {value} ({error:?})")))
        })
        .collect::<Result<_, _>>()
}

pub fn deserialize_pubkey_vec<'de, D>(deserializer: D) -> Result<Vec<Pubkey>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_pubkey_set(deserializer).map(|set| set.into_iter().collect())
}

pub fn deserialize_maybe_signature<'de, D>(deserializer: D) -> Result<Option<Signature>, D::Error>
where
    D: Deserializer<'de>,
{
    let sig: Option<&str> = Deserialize::deserialize(deserializer)?;
    sig.map(|sig| signature_decode(sig).map_err(de::Error::custom))
        .transpose()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, untagged)]
enum RustlsServerConfigSignedSelfSigned<'a> {
    Signed { cert: &'a str, key: &'a str },
    SelfSigned { self_signed_alt_names: Vec<String> },
}

impl<'a> RustlsServerConfigSignedSelfSigned<'a> {
    fn parse<D>(self) -> Result<rustls::ServerConfig, D::Error>
    where
        D: Deserializer<'a>,
    {
        let (certs, key) = match self {
            Self::Signed { cert, key } => {
                let cert_path = PathBuf::from(cert);
                let cert_bytes = fs::read(&cert_path).map_err(|error| {
                    de::Error::custom(format!("failed to read cert {cert_path:?}: {error:?}"))
                })?;
                let cert_chain = if cert_path.extension().is_some_and(|x| x == "der") {
                    vec![CertificateDer::from(cert_bytes)]
                } else {
                    rustls_pemfile::certs(&mut &*cert_bytes)
                        .collect::<Result<_, _>>()
                        .map_err(|error| {
                            de::Error::custom(format!("invalid PEM-encoded certificate: {error:?}"))
                        })?
                };

                let key_path = PathBuf::from(key);
                let key_bytes = fs::read(&key_path).map_err(|error| {
                    de::Error::custom(format!("failed to read key {key_path:?}: {error:?}"))
                })?;
                let key = if key_path.extension().is_some_and(|x| x == "der") {
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes))
                } else {
                    rustls_pemfile::private_key(&mut &*key_bytes)
                        .map_err(|error| {
                            de::Error::custom(format!("malformed PKCS #1 private key: {error:?}"))
                        })?
                        .ok_or_else(|| de::Error::custom("no private keys found"))?
                };

                (cert_chain, key)
            }
            Self::SelfSigned {
                self_signed_alt_names,
            } => {
                let cert =
                    rcgen::generate_simple_self_signed(self_signed_alt_names).map_err(|error| {
                        de::Error::custom(format!("failed to generate self-signed cert: {error:?}"))
                    })?;
                let cert_der = CertificateDer::from(cert.cert);
                let priv_key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
                (vec![cert_der], priv_key.into())
            }
        };

        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|error| de::Error::custom(format!("failed to use cert: {error:?}")))
    }
}

pub fn deserialize_maybe_rustls_server_config<'de, D>(
    deserializer: D,
) -> Result<Option<rustls::ServerConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    let config: Option<RustlsServerConfigSignedSelfSigned> =
        Deserialize::deserialize(deserializer)?;
    if let Some(config) = config {
        config.parse::<D>().map(Some)
    } else {
        Ok(None)
    }
}

pub fn deserialize_rustls_server_config<'de, D>(
    deserializer: D,
) -> Result<rustls::ServerConfig, D::Error>
where
    D: Deserializer<'de>,
{
    let config: RustlsServerConfigSignedSelfSigned = Deserialize::deserialize(deserializer)?;
    config.parse::<D>()
}

pub fn deserialize_affinity<'de, D>(deserializer: D) -> Result<Option<Vec<usize>>, D::Error>
where
    D: Deserializer<'de>,
{
    match Option::<&str>::deserialize(deserializer)? {
        Some(taskset) => parse_taskset(taskset).map(Some).map_err(de::Error::custom),
        None => Ok(None),
    }
}

pub fn parse_taskset(taskset: &str) -> Result<Vec<usize>, String> {
    let mut vec = parse_absolute_taskset(taskset)?;
    if let Some(cores) = affinity_linux::get_thread_affinity()
        .map_err(|error| format!("failed to get allowed cpus: {error:?}"))?
    {
        let mut cores = cores.into_iter().collect::<Vec<_>>();
        cores.sort();

        for core in vec.iter_mut() {
            if let Some(actual_core) = cores.get(*core) {
                *core = *actual_core;
            } else {
                return Err(format!(
                    "we don't have core {core}, available cores: {:?}",
                    (0..cores.len()).collect::<Vec<_>>()
                ));
            }
        }
    }
    Ok(vec)
}

fn parse_absolute_taskset(taskset: &str) -> Result<Vec<usize>, String> {
    let re = Regex::new(r"^(\d+)(?:-(\d+)(?::(\d+))?)?$").expect("valid regex");
    let mut set = HashSet::new();
    for cpulist in taskset.split(',') {
        let Some(caps) = re.captures(cpulist) else {
            return Err(format!("invalid cpulist: {cpulist}"));
        };

        let number = |index| {
            caps.get(index)
                .map(|value| value.as_str().parse::<usize>())
                .transpose()
                .map_err(|_| format!("invalid cpulist: {cpulist}"))
        };
        let start = number(1)?.expect("required start");
        let end = number(2)?.unwrap_or(start);
        let step = number(3)?.unwrap_or(1);
        if end < start || end >= ABSOLUTE_CPU_LIMIT || step == 0 {
            return Err(format!("invalid cpulist: {cpulist}"));
        }

        for cpu in (start..=end).step_by(step) {
            set.insert(cpu);
        }
    }

    let mut vec = set.into_iter().collect::<Vec<usize>>();
    vec.sort();

    Ok(vec)
}

#[cfg(test)]
mod cpu_affinity_tests {
    use super::ConfigTokio;

    #[test]
    fn absolute_ids_do_not_use_the_callers_relative_cpu_list() {
        let config: ConfigTokio =
            json5::from_str(r#"{worker_threads: 24, affinity_absolute: "24-27"}"#).unwrap();
        assert_eq!(config.worker_threads, Some(24));
        assert_eq!(config.affinity_absolute, Some(vec![24, 25, 26, 27]));
        assert_eq!(config.affinity, None);
    }

    #[test]
    fn invalid_absolute_masks_and_conflicting_modes_fail_at_parse_time() {
        for value in ["", "27-24", "24-27:0", "1024", "18446744073709551616"] {
            let config = format!(r#"{{affinity_absolute: "{value}"}}"#);
            assert!(json5::from_str::<ConfigTokio>(&config).is_err(), "{value}");
        }
        assert!(
            json5::from_str::<ConfigTokio>(r#"{affinity: "0", affinity_absolute: "24-27"}"#)
                .is_err()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn absolute_workers_can_widen_their_inherited_mask_without_moving_the_caller() {
        let allowed = affinity_linux::get_thread_affinity().unwrap().unwrap();
        let mut allowed = allowed.into_iter();
        let first = allowed.next().unwrap();
        let Some(other) = allowed.next() else {
            return;
        };
        std::thread::spawn(move || {
            affinity_linux::set_thread_affinity([first].into_iter()).unwrap();
            let config: ConfigTokio = json5::from_str(&format!(
                r#"{{worker_threads: 1, affinity_absolute: "{other}"}}"#
            ))
            .unwrap();
            let runtime = config.build_runtime("testAffinity").unwrap();
            let worker =
                runtime.spawn(async { affinity_linux::get_thread_affinity().unwrap().unwrap() });
            assert_eq!(runtime.block_on(worker).unwrap(), [other].into());
            assert_eq!(
                affinity_linux::get_thread_affinity().unwrap().unwrap(),
                [first].into()
            );
        })
        .join()
        .unwrap();
    }
}

/// Read legacy boolean keys without retaining state or enabling instrumentation.
pub fn discard_legacy_bool<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    bool::deserialize(deserializer).map(drop)
}
