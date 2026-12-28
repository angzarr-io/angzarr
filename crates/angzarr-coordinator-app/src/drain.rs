//! `drain`, what a pod's `preStop` hook runs beside the coordinator, whose image has no
//! shell: Kubernetes ends the business process before the sidecar, so the coordinator
//! is to hand off its work before either is told to stop.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use angzarr_embedded::Time;
use coded_diagnostic::Report;
use tokio::net::TcpStream;

use crate::error::AppError;

/// How often the coordinator is looked at.
const LOOKED_AT: Duration = Duration::from_millis(100);

/// The coordinator, `process`, told to stop as at SIGTERM, but to stay; ends once it has
/// stopped, when `management`, its port, is closed.
pub async fn drain(process: i32, management: SocketAddr, time: &dyn Time) -> Result<(), Report> {
    // SAFETY: `kill` takes two numbers and touches no memory of this process.
    if unsafe { libc::kill(process, libc::SIGUSR1) } != 0 {
        let ext_err_txt = std::io::Error::last_os_error().to_string();
        let not_told = AppError::NotTold {
            process,
            ext_err_txt,
        };
        return Err(Report::of(&not_told));
    }
    let at = SocketAddr::new(reached(management.ip()), management.port());
    while TcpStream::connect(at).await.is_ok() {
        time.sleep(LOOKED_AT).await;
    }
    Ok(())
}

/// Where a listener on `ip` is reached from this machine.
fn reached(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(ip) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(ip) if ip.is_unspecified() => Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    }
}

#[cfg(test)]
#[path = "drain.test.rs"]
mod tests;
