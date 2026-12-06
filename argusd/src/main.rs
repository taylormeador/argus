use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

use argusd::{driver, node};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Print tracing events to stderr, filtered by RUST_LOG (e.g. RUST_LOG=debug).
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args: Vec<String> = env::args().collect();

    let port: u16 = args
        .get(2)
        .expect("missing port arg")
        .parse()
        .expect("port must be an integer");

    // The IP peers should use to reach this node. The socket binds to 0.0.0.0,
    // so it can't tell us this itself.
    let advertised_ip: IpAddr = args
        .get(1)
        .expect("missing advertised IP arg")
        .parse()
        .expect("advertised IP must be a valid IP address");
    let advertised_address = SocketAddr::new(advertised_ip, port);

    let t0 = Instant::now(); // TODO will this cause issues since the loop hasnt started?

    // give node A the address of node B
    let mut peers = Vec::new();
    if port == 8080 {
        let peer = node::Peer {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 10, 110)), 8081),
        };
        peers.push(peer);
    }
    let swim_config = node::SWIMConfig {
        protocol_period: Duration::from_millis(1000),
        ping_timeout: Duration::from_millis(500),
        sync_interval: Duration::from_secs(15),
        piggyback_lambda: 4,
        suspect_timeout_lambda: 5,
        probing_subgroup_size: 3,
    };
    let node = node::Node::new(advertised_address, t0, 42, peers, swim_config);

    let addr = format!("0.0.0.0:{port}");
    let socket = UdpSocket::bind(addr).await?;
    let token = CancellationToken::new();
    let _ = driver::run(node, socket, token).await?;
    Ok(())
}
