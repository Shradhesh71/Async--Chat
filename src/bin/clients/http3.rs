use std::{net::SocketAddr, sync::Arc, time::Duration};

use bytes::{Bytes, Buf};
use h3::client;
use h3_quinn::Connection;
use http::{Request, Method};
use quinn::{Endpoint, crypto::rustls::QuicClientConfig};
use rustls::ClientConfig;
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install default crypto provider for rustls
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut endpoint = Endpoint::client("0.0.0.0:0".parse::<SocketAddr>()?)?;

    let rustls_config = ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(SkipVerification))
        .with_no_client_auth();

    let quic_config = QuicClientConfig::try_from(rustls_config)?;

    let mut client_config = quinn::ClientConfig::new(Arc::new(quic_config));

    // configure transport to prevent idle timeout
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(Duration::from_secs(600).try_into().unwrap())); // 10 minutes
    transport.keep_alive_interval(Some(Duration::from_secs(5))); // send keep-alive every 5 seconds
    
    client_config.transport_config(Arc::new(transport));

    endpoint.set_default_client_config(client_config);

    let conn = endpoint.connect("127.0.0.1:8000".parse()?, "localhost")?.await?;

    let quic_conn = Connection::new(conn);

    let (mut h3_conn, mut send_request) = client::new(quic_conn).await?;

    println!("Connected to HTTP/3 server!");

    // username
    print!("Enter username: ");
    use std::io::{self, Write};
    io::stdout().flush()?;
    let mut username = String::new();
    io::stdin().read_line(&mut username)?;
    let username = username.trim().to_string();

    // send connect request
    let req = Request::builder()
        .method(Method::POST)
        .uri("https://localhost:8000/connect")
        .header("x-user", &username)
        .body(())?;

    let mut stream = send_request.send_request(req).await?;
    stream.finish().await?;

    // spawn task to receive messages from server
    let read_task = tokio::spawn(async move {
        loop {
            match stream.recv_data().await {
                Ok(Some(data)) => {
                    let text = String::from_utf8_lossy(data.chunk());
                    println!("{}", text);
                }
                Ok(None) => continue,
                Err(_) => break,
            }
        }
    });

    // spawn task to drive the connection
    tokio::spawn(async move {
        let _ = h3_conn.wait_idle().await;
    });

    // Read from stdin and send messages
    let stdin = tokio::io::stdin();
    let mut stdin = BufReader::new(stdin);
    let mut line = String::new();

    loop {
        line.clear();
        match stdin.read_line(&mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed == "/quit" {
                    // Send quit message
                    let req = Request::builder()
                        .method(Method::POST)
                        .uri("https://localhost:8000/send")
                        .header("x-user", &username)
                        .body(())?;

                    let mut stream = send_request.send_request(req).await?;
                    stream.send_data(Bytes::from(trimmed.to_string())).await?;
                    stream.finish().await?;
                    
                    // Wait for response
                    let _ = stream.recv_response().await?;
                    break;
                }

                // Send message
                let req = Request::builder()
                    .method(Method::POST)
                    .uri("https://localhost:8000/send")
                    .header("x-user", &username)
                    .body(())?;

                let mut stream = send_request.send_request(req).await?;
                stream.send_data(Bytes::from(trimmed.to_string())).await?;
                stream.finish().await?;
                
                // Wait for response
                let _ = stream.recv_response().await?;
            }
        }
    }

    read_task.abort();
    println!("\nDisconnected");
    Ok(())
}

#[derive(Debug)]
struct SkipVerification;

impl rustls::client::danger::ServerCertVerifier for SkipVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

