//! What OpenTelemetry's standard variables say, read from what the host hands over of its
//! environment. One that is set to nothing counts as not set, as the standard has it.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use file_system::Fs;
use opentelemetry_sdk::trace::Sampler;
use tonic::metadata::{Ascii, MetadataKey, MetadataValue};
use tonic::transport::Uri;

use crate::error::{Takes, Unusable};

const DISABLED: &str = "OTEL_SDK_DISABLED";
const SERVICE_NAME: &str = "OTEL_SERVICE_NAME";
const ATTRIBUTES: &str = "OTEL_RESOURCE_ATTRIBUTES";
const INTERVAL: &str = "OTEL_METRIC_EXPORT_INTERVAL";
const SAMPLER: &str = "OTEL_TRACES_SAMPLER";
const RATIO: &str = "OTEL_TRACES_SAMPLER_ARG";
const DELAY: &str = "OTEL_BSP_SCHEDULE_DELAY";
/// The longest time that a variable takes: above some, what sends panics.
const DAY: Duration = Duration::from_hours(24);
/// The attribute that names a service.
pub(crate) const NAME: &str = "service.name";

/// What is sent: each may have an address of its own, and all that goes with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Signal {
    Measures,
    Traces,
}

impl Signal {
    /// Its place in the name of a variable that is for it alone.
    fn infix(self) -> &'static str {
        match self {
            Signal::Measures => "METRICS_",
            Signal::Traces => "TRACES_",
        }
    }

    /// The variable that says by what it is sent.
    fn exporter(self) -> &'static str {
        match self {
            Signal::Measures => "OTEL_METRICS_EXPORTER",
            Signal::Traces => "OTEL_TRACES_EXPORTER",
        }
    }

    /// What is asked for over HTTP, where the address names the collector alone.
    fn path(self) -> &'static str {
        match self {
            Signal::Measures => "/v1/metrics",
            Signal::Traces => "/v1/traces",
        }
    }
}

/// Where a signal goes, and how. It holds passwords, so nothing writes it.
pub(crate) struct To {
    pub address: String,
    /// The variable that says `address`.
    pub said_by: String,
    /// The address as it may be told: its scheme, its host and its port.
    pub place: String,
    pub over_http: bool,
    pub within: Duration,
    pub headers: Headers,
    /// The certificate that the collector's is checked by, in place of the system's, and
    /// the variable that names it.
    pub certificate: Option<(String, Vec<u8>)>,
    pub is_encrypted: bool,
}

pub(crate) type Headers = Vec<(MetadataKey<Ascii>, MetadataValue<Ascii>)>;

/// Which steps are sent, and how long one waits for more to go with it.
pub(crate) struct Recorded {
    pub sampler: Sampler,
    pub delay: Duration,
}

/// All of it, checked.
pub(crate) struct Settings {
    pub measures: Option<(To, Duration)>,
    pub traces: Option<(To, Recorded)>,
    /// What the service is told by, over what its program says of it.
    pub attributes: BTreeMap<String, String>,
    pub unusable: Vec<Unusable>,
    /// What asks for it to be compressed: it is sent as it is.
    pub compressed: Option<Unusable>,
    /// The variables that say that nothing is sent, wherever to, if any do.
    pub off: Option<&'static str>,
}

impl Settings {
    /// What `told`, the environment, says, a certificate read on `fs`.
    pub(crate) fn told(told: &BTreeMap<String, String>, fs: &dyn Fs) -> Settings {
        let from = Told { told, fs };
        let mut settings = Settings {
            measures: None,
            traces: None,
            attributes: BTreeMap::new(),
            unusable: Vec::new(),
            compressed: None,
            off: from.off(),
        };
        if settings.off.is_some() {
            return settings;
        }
        settings.measures = settings.used(from.measures());
        settings.traces = settings.used(from.traces());
        if settings.measures.is_none() && settings.traces.is_none() {
            return settings;
        }
        let measures = settings.measures.as_ref().map(|_| Signal::Measures);
        let traces = settings.traces.as_ref().map(|_| Signal::Traces);
        let sent = [measures, traces].into_iter().flatten();
        settings.compressed = { sent }.find_map(|signal| from.compressed(signal));
        match from.attributes() {
            Ok(attributes) => settings.attributes = attributes,
            Err(unusable) => {
                settings.refused(unusable);
                (settings.measures, settings.traces) = (None, None);
            }
        }
        settings
    }

    /// What was read of a signal, unless it cannot be used, which is kept.
    pub(crate) fn used<T>(&mut self, read: Result<Option<T>, Unusable>) -> Option<T> {
        read.unwrap_or_else(|unusable| {
            self.refused(unusable);
            None
        })
    }

    /// `unusable` too, once, though both signals may be told by it.
    fn refused(&mut self, unusable: Unusable) {
        if !self.unusable.contains(&unusable) {
            self.unusable.push(unusable);
        }
    }
}

struct Told<'a> {
    told: &'a BTreeMap<String, String>,
    fs: &'a dyn Fs,
}

/// A variable that is set, and to what.
type Set<'a> = (String, &'a str);

pub(crate) fn unusable(variable: &str, takes: Takes) -> Unusable {
    let variable = variable.to_string();
    Unusable { variable, takes }
}

impl<'a> Told<'a> {
    fn set(&self, variable: &str) -> Option<&'a str> {
        let set = self.told.get(variable).map(|value| value.trim());
        set.filter(|value| !value.is_empty())
    }

    /// The variable that says `what` for `signal`: its own, else the one for both.
    fn of(&self, signal: Signal, what: &str) -> Option<Set<'a>> {
        [signal.infix(), ""].into_iter().find_map(|infix| {
            let variable = format!("OTEL_EXPORTER_OTLP_{infix}{what}");
            self.set(&variable).map(|value| (variable, value))
        })
    }

    /// What says that neither is sent.
    fn off(&self) -> Option<&'static str> {
        let disabled = self.set(DISABLED);
        let is_none = |signal| !self.is_wanted(signal);
        if disabled.is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            return Some("OTEL_SDK_DISABLED is true");
        }
        let are_none = is_none(Signal::Measures) && is_none(Signal::Traces);
        are_none.then_some("OTEL_TRACES_EXPORTER and OTEL_METRICS_EXPORTER are none")
    }

    /// Whether `signal` is to be sent at all: `none` is the standard's way to leave it out.
    fn is_wanted(&self, signal: Signal) -> bool {
        self.set(signal.exporter()) != Some("none")
    }

    fn measures(&self) -> Result<Option<(To, Duration)>, Unusable> {
        let Some(to) = self.to(Signal::Measures)? else {
            return Ok(None);
        };
        Ok(Some((to, self.time(INTERVAL, Duration::from_mins(1))?)))
    }

    fn time(&self, variable: &str, unless: Duration) -> Result<Duration, Unusable> {
        let set = self.set(variable);
        milliseconds(set.map(|value| (variable.to_string(), value)), unless)
    }

    fn traces(&self) -> Result<Option<(To, Recorded)>, Unusable> {
        let Some(to) = self.to(Signal::Traces)? else {
            return Ok(None);
        };
        let recorded = Recorded {
            sampler: self.sampler()?,
            delay: self.time(DELAY, Duration::from_secs(5))?,
        };
        Ok(Some((to, recorded)))
    }

    /// Where `signal` goes; none where no address is given: the standard's own,
    /// `localhost`, would have most programs send to nobody.
    fn to(&self, signal: Signal) -> Result<Option<To>, Unusable> {
        let address = self.of(signal, "ENDPOINT");
        let Some((said_by, address)) = address.filter(|_| self.is_wanted(signal)) else {
            return Ok(None);
        };
        let uri = address_of(address).ok_or_else(|| unusable(&said_by, Takes::Address))?;
        let is_encrypted = uri.scheme_str() == Some("https");
        let over_http = self.over_http(signal)?;
        if over_http && is_encrypted {
            return Err(unusable(&said_by, Takes::Unencrypted));
        }
        let certificate = match is_encrypted {
            true => self.certificate(signal)?,
            false => None,
        };
        // Without a login: nothing sends it, and the connection's own lines would tell it.
        let place = place(&uri);
        let after = address.split_once("://").map_or("", |(_, rest)| rest);
        let after = after.find(['/', '?', '#']).map_or("", |end| &after[end..]);
        // The one for both names the collector alone; the signal's own names it all.
        let address = match over_http && !said_by.contains(signal.infix()) {
            true => format!("{place}{}{}", after.trim_end_matches('/'), signal.path()),
            false => format!("{place}{after}"),
        };
        Ok(Some(To {
            address,
            said_by,
            place,
            over_http,
            within: milliseconds(self.of(signal, "TIMEOUT"), Duration::from_secs(10))?,
            headers: self.headers(signal)?,
            certificate,
            is_encrypted,
        }))
    }

    fn over_http(&self, signal: Signal) -> Result<bool, Unusable> {
        match self.of(signal, "PROTOCOL") {
            None | Some((_, "grpc")) => Ok(false),
            Some((_, "http/protobuf")) => Ok(true),
            Some((variable, _)) => Err(unusable(&variable, Takes::Protocol)),
        }
    }

    /// The variable that asks for `signal` to be compressed, which nothing here can.
    fn compressed(&self, signal: Signal) -> Option<Unusable> {
        let (variable, _) = (self.of(signal, "COMPRESSION")).filter(|(_, how)| *how != "none")?;
        Some(unusable(&variable, Takes::Uncompressed))
    }

    fn headers(&self, signal: Signal) -> Result<Headers, Unusable> {
        let Some((variable, value)) = self.of(signal, "HEADERS") else {
            return Ok(Vec::new());
        };
        let header = |(name, value): (String, String)| {
            let name = MetadataKey::from_bytes(name.as_bytes()).ok()?;
            let value = MetadataValue::try_from(value).ok()?;
            // Over HTTP one beyond ASCII would be left out, and the collector refuse.
            value.to_str().is_ok().then_some((name, value))
        };
        let headers = pairs(value).and_then(|pairs| pairs.into_iter().map(header).collect());
        headers.ok_or_else(|| unusable(&variable, Takes::Headers))
    }

    fn certificate(&self, signal: Signal) -> Result<Option<(String, Vec<u8>)>, Unusable> {
        let Some((variable, path)) = self.of(signal, "CERTIFICATE") else {
            return Ok(None);
        };
        let read = self.fs.read(Path::new(path)).ok();
        let begins = b"-----BEGIN CERTIFICATE-----";
        let is_one = |pem: &Vec<u8>| pem.windows(begins.len()).any(|part| part == begins);
        match read.filter(is_one) {
            Some(read) => Ok(Some((variable, read))),
            None => Err(unusable(&variable, Takes::Certificate)),
        }
    }

    /// Which traces are recorded: all, or as whoever sent the message decided, unless said.
    fn sampler(&self) -> Result<Sampler, Unusable> {
        let said = self.set(SAMPLER).unwrap_or("parentbased_always_on");
        let own = said.strip_prefix("parentbased_");
        let sampler = match own.unwrap_or(said) {
            "always_on" => Sampler::AlwaysOn,
            "always_off" => Sampler::AlwaysOff,
            "traceidratio" => Sampler::TraceIdRatioBased(self.ratio()?),
            _ => return Err(unusable(SAMPLER, Takes::Sampler)),
        };
        Ok(match own {
            Some(_) => Sampler::ParentBased(Box::new(sampler)),
            None => sampler,
        })
    }

    fn ratio(&self) -> Result<f64, Unusable> {
        let ratio = self.set(RATIO).unwrap_or("1").parse().ok();
        let ratio = ratio.filter(|ratio| (0.0..=1.0).contains(ratio));
        ratio.ok_or_else(|| unusable(RATIO, Takes::Ratio))
    }

    fn attributes(&self) -> Result<BTreeMap<String, String>, Unusable> {
        let listed = pairs(self.set(ATTRIBUTES).unwrap_or_default());
        let listed = listed.ok_or_else(|| unusable(ATTRIBUTES, Takes::Attributes))?;
        let mut attributes = BTreeMap::from_iter(listed);
        if let Some(name) = self.set(SERVICE_NAME) {
            is_text(name).ok_or_else(|| unusable(SERVICE_NAME, Takes::Text))?;
            attributes.insert(NAME.to_string(), name.to_string());
        }
        Ok(attributes)
    }
}

fn milliseconds(set: Option<Set<'_>>, unless: Duration) -> Result<Duration, Unusable> {
    let Some((variable, value)) = set else {
        return Ok(unless);
    };
    let read = value.parse().ok().map(Duration::from_millis);
    let read = read.filter(|time| !time.is_zero() && *time <= DAY);
    read.ok_or_else(|| unusable(&variable, Takes::Milliseconds))
}

/// `address`, which names a host over HTTP. One with an `@` after its host is none: there,
/// a `/`, `?` or `#` of a password was taken for the end of the host, and the password's
/// beginning for a host and a port.
fn address_of(address: &str) -> Option<Uri> {
    let rest = ["http://", "https://"]
        .iter()
        .find_map(|scheme| address.strip_prefix(scheme))?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let is_whole = !rest[end..].contains('@');
    let uri: Uri = address.parse().ok()?;
    let authority = uri.authority()?;
    let host = authority.host();
    // What is no number is taken for a port all the same.
    let has_a_port = authority.port_u16().is_some() || authority.as_str().ends_with(host);
    (is_whole && !host.is_empty() && has_a_port).then_some(uri)
}

fn place(uri: &Uri) -> String {
    let scheme = uri.scheme_str().unwrap_or_default();
    let host = uri.host().unwrap_or_default();
    let port = uri.port().map(|port| format!(":{port}"));
    format!("{scheme}://{host}{}", port.unwrap_or_default())
}

/// Nothing where `text` was no UTF-8: a host tells what of it was none by the character for
/// that ([`String::from_utf8_lossy`]).
fn is_text(text: &str) -> Option<()> {
    (!text.contains(char::REPLACEMENT_CHARACTER)).then_some(())
}

/// `text`, a list as `name=value,name=value`, read, the values without their codes; none
/// where one is no such pair.
fn pairs(text: &str) -> Option<Vec<(String, String)>> {
    let listed = text.split(',').map(str::trim).filter(|one| !one.is_empty());
    let pair = |one: &str| {
        let (name, value) = one.split_once('=')?;
        let name = name.trim();
        (!name.is_empty()).then_some(())?;
        Some((name.to_string(), decoded(value.trim())?))
    };
    is_text(text)?;
    listed.map(pair).collect()
}

/// `text` with each `%` and two digits as the byte that they say; none where that is no
/// text.
fn decoded(text: &str) -> Option<String> {
    let mut parts = text.split('%');
    let mut bytes = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        let digits = part.get(..2)?;
        bytes.push(u8::from_str_radix(digits, 16).ok()?);
        bytes.extend_from_slice(&part.as_bytes()[2..]);
    }
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
#[path = "settings.test.rs"]
mod tests;
