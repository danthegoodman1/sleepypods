//! A managed connection must reach the sidecar of the selected projection.
//! HTTP tries the Pod first, then the Service. Passthrough uses the Service.
//! Each new connection verifies the same identity before any client bytes.
//! The revision isolates pools and failed addresses across drain revival,
//! even though the sidecar retains its original projection generation.

use std::{
    collections::HashSet,
    fmt, io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::Duration,
};

use http::{uri::Authority, Uri};
use sleepypods_api::ids::{is_dns_label, DNS_LABEL_MAX_LEN};
use sleepypods_observability::PodRouteOutcome;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
};

/// What a Pod connection may take, TCP connect and claim together, before
/// frontline uses the Service.
pub const POD_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(250);

/// The first byte of a claim. No HTTP/1.1 request or HTTP/2 preface starts
/// with it.
const CLAIM_MARK: u8 = 0;
const CLAIM_PREFIX: &[u8] = b"\0sleepypods-query/2 ";
/// A claim carries an instance ID, which is a DNS label.
const MAX_CLAIM_BYTES: usize = CLAIM_PREFIX.len() + DNS_LABEL_MAX_LEN + 1 + 20 + 1;
/// Failed Pod routes one proxy remembers. A full memory starts over.
const MAX_FAILED_POD_ROUTES: usize = 4096;

/// A Pod address frontline tries before the Service: the instance the sidecar
/// there must serve and the revision that recorded the address.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PodRoute {
    instance_id: String,
    projection: u64,
    revision: u64,
    address: Option<SocketAddr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidPodRoute {
    /// The instance ID is not a DNS label.
    InstanceId(String),
    /// The Service origin has no authority, or cannot carry the route.
    InvalidOrigin,
}

impl PodRoute {
    pub fn new(
        instance_id: impl Into<String>,
        projection: u64,
        revision: u64,
        address: Option<SocketAddr>,
    ) -> Result<Self, InvalidPodRoute> {
        let instance_id = instance_id.into();
        if !is_dns_label(&instance_id) {
            return Err(InvalidPodRoute::InstanceId(instance_id));
        }
        Ok(Self {
            instance_id,
            projection,
            revision,
            address,
        })
    }

    #[cfg(test)]
    pub fn address(&self) -> SocketAddr {
        self.address.expect("route has a Pod")
    }

    /// Keep managed identities distinct in Hyper's origin-keyed pool. The
    /// authority written to the app never contains this private prefix.
    pub fn origin(&self, service: &Uri) -> Result<Uri, InvalidPodRoute> {
        let authority = service.authority().ok_or(InvalidPodRoute::InvalidOrigin)?;
        let host = authority_without_userinfo(authority);
        let address = self.address.map_or_else(
            || "service".to_owned(),
            |a| format!("{}_{}", a.ip().to_string().replace(':', "-"), a.port()),
        );
        let routed = format!(
            "{}.{}.{}.{address}@{host}",
            self.instance_id, self.projection, self.revision
        );
        let mut parts = service.clone().into_parts();
        parts.authority =
            Some(Authority::try_from(routed).map_err(|_| InvalidPodRoute::InvalidOrigin)?);
        Uri::from_parts(parts).map_err(|_| InvalidPodRoute::InvalidOrigin)
    }

    pub(crate) fn from_origin(uri: &Uri) -> Option<Self> {
        let (userinfo, _) = uri.authority()?.as_str().rsplit_once('@')?;
        let mut fields = userinfo.splitn(4, '.');
        let instance_id = fields.next()?;
        let projection = fields.next()?.parse().ok()?;
        let revision = fields.next()?.parse().ok()?;
        let address = match fields.next()? {
            "service" => None,
            address => {
                let (ip, port) = address.rsplit_once('_')?;
                let ip: IpAddr = ip.replace('-', ":").parse().ok()?;
                Some(SocketAddr::new(ip, port.parse().ok()?))
            }
        };
        Self::new(instance_id, projection, revision, address).ok()
    }

    /// Both the TCP connect and this confirmation consume the setup budget.
    pub async fn verify(&self, mut stream: TcpStream, budget: Duration) -> io::Result<TcpStream> {
        let line = claim_line(&self.instance_id, self.projection);
        tokio::time::timeout(budget, claim(&mut stream, line))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        Ok(stream)
    }
}

/// Pod-route connection attempts, one count per outcome.
#[derive(Debug)]
pub(crate) struct PodRouteConnects([AtomicU64; PodRouteOutcome::ALL.len()]);

static POD_ROUTE_CONNECTS: PodRouteConnects = PodRouteConnects::new();

/// Every proxy's Pod-route attempts since the process started.
pub(crate) fn pod_route_connects() -> &'static PodRouteConnects {
    &POD_ROUTE_CONNECTS
}

impl PodRouteConnects {
    pub(crate) const fn new() -> Self {
        Self([const { AtomicU64::new(0) }; PodRouteOutcome::ALL.len()])
    }

    /// Attempts that ended with `outcome`.
    pub(crate) fn get(&self, outcome: PodRouteOutcome) -> u64 {
        self.0[outcome as usize].load(Ordering::Relaxed)
    }

    pub(crate) fn count(&self, outcome: PodRouteOutcome) {
        self.0[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }
}

/// The Pod routes one proxy has seen fail, so a stale Pod address costs one
/// attempt per route revision.
#[derive(Clone, Debug)]
pub(crate) struct PodRoutes {
    failed: Arc<Mutex<HashSet<PodRoute>>>,
    connects: &'static PodRouteConnects,
}

impl Default for PodRoutes {
    fn default() -> Self {
        Self {
            failed: Arc::default(),
            connects: pod_route_connects(),
        }
    }
}

impl PodRoutes {
    /// Routes whose attempts count in `connects` instead of the process total.
    #[cfg(test)]
    fn counted_in(connects: &'static PodRouteConnects) -> Self {
        Self {
            failed: Arc::default(),
            connects,
        }
    }

    /// Connects to the Pod and has its sidecar confirm the instance, within
    /// [`POD_ATTEMPT_TIMEOUT`] or `budget`, whichever is shorter. `None` means
    /// the caller uses the Service.
    pub(crate) async fn connect(&self, route: &PodRoute, budget: Duration) -> Option<TcpStream> {
        let address = route.address?;
        if self.failed().contains(route) {
            self.connects.count(PodRouteOutcome::KnownFailed);
            return None;
        }
        let attempt = async {
            let mut stream =
                TcpStream::connect(address)
                    .await
                    .map_err(|error| match error.kind() {
                        io::ErrorKind::ConnectionRefused => PodRouteOutcome::Refused,
                        _ => PodRouteOutcome::Error,
                    })?;
            crate::listener::configure_socket(&stream).map_err(|_| PodRouteOutcome::Error)?;
            claim(
                &mut stream,
                claim_line(&route.instance_id, route.projection),
            )
            .await
            .map_err(|_| PodRouteOutcome::ClaimRejected)?;
            Ok(stream)
        };
        let outcome = match tokio::time::timeout(POD_ATTEMPT_TIMEOUT.min(budget), attempt).await {
            Ok(Ok(stream)) => {
                self.connects.count(PodRouteOutcome::Pod);
                return Some(stream);
            }
            Ok(Err(outcome)) => outcome,
            Err(_) => PodRouteOutcome::Timeout,
        };
        self.connects.count(outcome);
        let mut failed = self.failed();
        if failed.len() >= MAX_FAILED_POD_ROUTES {
            failed.clear();
        }
        failed.insert(route.clone());
        None
    }

    fn failed(&self) -> std::sync::MutexGuard<'_, HashSet<PodRoute>> {
        self.failed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Use a distinct response marker so an echo cannot confirm a route.
fn acknowledge(line: &mut [u8]) {
    line[..CLAIM_PREFIX.len()].copy_from_slice(b"\0sleepypods-ready/2 ");
}
async fn claim(stream: &mut TcpStream, mut line: Vec<u8>) -> io::Result<()> {
    stream.write_all(&line).await?;
    acknowledge(&mut line);
    let mut echo = [0; MAX_CLAIM_BYTES];
    stream.read_exact(&mut echo[..line.len()]).await?;
    if echo[..line.len()] != *line {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the sidecar at the Pod address serves another instance",
        ));
    }
    Ok(())
}

/// Reads a connection's instance claim, if it opens with one, and acknowledges it
/// when it names `instance_id`. Returns `None` after the acknowledgement, or the first
/// byte of a connection that opens with anything else, which is plain HTTP;
/// [`SidecarIo::new`] then serves the connection. A claim for another
/// instance, or a malformed one, is an error, and the caller closes the
/// connection without serving a request.
pub async fn read_instance_claim<IO>(
    io: &mut IO,
    instance_id: &str,
    projection: u64,
) -> io::Result<Option<u8>>
where
    IO: AsyncRead + AsyncWrite + Unpin,
{
    let mut line = [0; MAX_CLAIM_BYTES];
    if io.read(&mut line[..1]).await? == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    if line[0] != CLAIM_MARK {
        return Ok(Some(line[0]));
    }
    let mut length = 1;
    // The client sends nothing after its claim until the acknowledgement arrives.
    loop {
        if length == line.len() {
            return Err(invalid_claim("the instance claim is too long"));
        }
        let read = io.read(&mut line[length..]).await?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        length += read;
        if let Some(end) = line[..length].iter().position(|byte| *byte == b'\n') {
            if end + 1 != length {
                return Err(invalid_claim("bytes followed the instance claim"));
            }
            break;
        }
    }
    let mut expected = claim_line(instance_id, projection);
    if line[..length] != *expected {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the instance claim names another instance",
        ));
    }
    acknowledge(&mut expected);
    io.write_all(&expected).await?;
    io.flush().await?;
    Ok(None)
}

fn claim_line(instance_id: &str, projection: u64) -> Vec<u8> {
    let mut line = Vec::with_capacity(MAX_CLAIM_BYTES);
    line.extend_from_slice(CLAIM_PREFIX);
    line.extend_from_slice(instance_id.as_bytes());
    line.push(b' ');
    line.extend_from_slice(projection.to_string().as_bytes());
    line.push(b'\n');
    line
}

fn invalid_claim(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// `host[:port]` of an authority.
pub(crate) fn authority_without_userinfo(authority: &Authority) -> &str {
    let value = authority.as_str();
    value.rsplit_once('@').map_or(value, |(_, host)| host)
}

/// A sidecar connection after [`read_instance_claim`]: a plain HTTP
/// connection yields its first byte again.
#[derive(Debug)]
pub struct SidecarIo<IO> {
    first: Option<u8>,
    io: IO,
}

impl<IO> SidecarIo<IO> {
    /// `io` after [`read_instance_claim`] returned `first`.
    pub fn new(io: IO, first: Option<u8>) -> Self {
        Self { first, io }
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for SidecarIo<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() > 0 {
            if let Some(first) = self.first.take() {
                buf.put_slice(&[first]);
                return Poll::Ready(Ok(()));
            }
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for SidecarIo<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

impl fmt::Display for InvalidPodRoute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InstanceId(value) => write!(f, "instance ID {value:?} is not a DNS label"),
            Self::InvalidOrigin => f.write_str("the Service origin cannot carry a Pod route"),
        }
    }
}

impl std::error::Error for InvalidPodRoute {}

#[cfg(test)]
mod tests;
