use std::{collections::HashMap, sync::Arc, vec};

use bytes::{Bytes, Buf};
use h3::{server::{Connection as H3Connection, RequestStream}};
use h3_quinn::Connection as H3QuinnConnection;
use quinn::{Endpoint, ServerConfig};
use rcgen::generate_simple_self_signed;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::{sync::{Mutex, mpsc}};
use http::{Request, Response, StatusCode};

type Clients = Arc<Mutex<HashMap<String, mpsc::Sender<Vec<u8>>>>>;

#[tokio::main]
async fn main(){
    let endpoint = make_server();
    println!("HTTP/3 server runing on 127.0.0.0:8000");

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    while let Some(conn) = endpoint.accept().await {
        let clients = clients.clone();

        tokio::spawn(async move {
            let quic_conn = match conn.await {
                Ok(c) => c,
                Err(_) => return
            };

            println!("new addr is connect: {:?}", quic_conn.remote_address());

            let h3_quic = H3QuinnConnection::new(quic_conn);

            let mut h3_conn = match H3Connection::new(h3_quic).await {
                Ok(c) => c,
                Err(_) => return
            };

            while let Some(resolver) = h3_conn.accept().await.unwrap() {
            let clients = clients.clone();

            tokio::spawn(async move {
                let (req, stream) = match resolver.resolve_request().await {
                    Ok(v) =>v,
                    Err(e) => {
                        eprintln!("failed to resolve request: {:?}", e);
                        return;
                    }
                };

                if let Err(e) = handle_http3(req, stream, clients).await {
                    eprintln!("request error: {:?}", e);
                }
            });
        }
        });
    }
}

 
async fn handle_http3(
    req: Request<()>,
    mut stream: RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    clients: Clients,
)  -> Result<(), Box<dyn std::error::Error>>
{
    let _ = stream;
    match (req.method().as_str(), req.uri().path()) {
        ("POST", "/connect") => {
            handle_connect(req, stream, clients).await?;
            return Ok(());
        },
        ("POST", "/send") => handle_send(req, stream, clients).await?,
        _ => {
            let resp = Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(())
                .unwrap();
            stream.send_response(resp).await?;
        }
    }
    Ok(())
}

async fn handle_connect<S>(
    req: Request<()>,
    mut stream: RequestStream<S, Bytes>,
    clients: Clients,
)-> Result<(), Box<dyn std::error::Error>>
where
    S: h3::quic::BidiStream<Bytes>,
{
    let username = req
        .headers()
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("anonymous")
        .to_string();

    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(32);

    clients.lock().await.insert(username.clone(), tx);

    broadcast(&clients, format!("*** {} joined ***", username)).await;

    let resp = Response::builder()
        .status(StatusCode::OK)
        .body(())
        .unwrap();

    stream.send_response(resp).await?;

    // stream messages to client
    while let Some(msg) = rx.recv().await {
        stream.send_data(Bytes::from(msg)).await?;
    }

    Ok(())
}

async fn handle_send<S>(
    req: Request<()>,
    mut stream: RequestStream<S, Bytes>,
    clients: Clients,
) -> Result<(), Box<dyn std::error::Error>>
where
    S: h3::quic::BidiStream<Bytes>,
{
    let username = req.headers().get("x-user")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("anonymous")
        .to_string();

    let data = match stream.recv_data().await? {
        Some(d)=>d,
        None => return Ok(())
    };

    let text = String::from_utf8_lossy(&data.chunk()).to_string();

    // Get the sender for this user
    let tx = {
        let clients_guard = clients.lock().await;
        clients_guard.get(&username).cloned()
    };

    let tx = match tx {
        Some(t) => t,
        None => {
            let resp = Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .body(())
                .unwrap();
            stream.send_response(resp).await?;
            return Ok(());
        }
    };

    // Handle commands
    if text.starts_with("/") {
        if text.starts_with("/dm ") {
            dm_message(text.clone(), &username, &clients, &tx).await;
        } else {
            handle_command(text.clone(), &username, &clients, &tx).await;
        }
    } else {
        // Broadcast regular message
        let msg = format!("{}: {}", username, text);
        broadcast(&clients, msg).await;
    }

    let resp = Response::builder().status(StatusCode::OK).body(()).unwrap();

    stream.send_response(resp).await?;

    Ok(())
}

fn make_server() -> Endpoint{
    let cert = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_der = cert.cert.der().clone();

    let keypair= cert.signing_key.serialize_der();
    let key: PrivateKeyDer<'static>  = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(keypair));

    let mut server_config = ServerConfig::with_single_cert(vec![cert_der], key).unwrap();
    server_config.transport = Arc::new(quinn::TransportConfig::default());

    Endpoint::server(server_config, "127.0.0.1:8000".parse().unwrap()).unwrap()
}

async fn dm_message(
    text: String,
    username: &str,
    clients: &Clients,
    tx: &mpsc::Sender<Vec<u8>>
){  
    let name_plus_mess = text.trim_start_matches("/dm ").trim();
    
    let mut parts = name_plus_mess.splitn(2,' ');
    let to_username = match parts.next() {
        Some(u) if !u.is_empty() => u,
        _ => {
            let _ = tx.try_send(b"Usage: /dm <username> <message>".into());
            return ;
        }
    };

    let msg = match parts.next() {
        Some(m) if !m.is_empty() => m,
        _ => {
            let _ = tx.try_send(b"Usage: /dm <username> <message>".into());
            return ;
        }
    };

    let recv_tx = {
        let clients_guard = clients.lock().await;
        clients_guard
            .get(to_username)
            .cloned()
    };
    
    match recv_tx {
         Some(receiver) => {
            let to_receiver = format!("[DM from {}]: {}", username, msg);
            let dm_msg = to_receiver.into();

            match receiver.try_send(dm_msg) {
                Ok(_) => {
                    let _ = tx.try_send(b"DM delivered".into());
                }
                Err(_) => {
                    let _ = tx.try_send(b"DM dropped: receiver is busy".into());
                }
            }
        }
        None => {
            let _ = tx.try_send(b"Receiver username not found".into());
        }
    }
}

async fn handle_command(
    cmd: String,
    username: &str,
    clients: &Clients,
    tx: &mpsc::Sender<Vec<u8>>
){
    match cmd.as_str() {
        "/who" => {
            let clients_guard = clients.lock().await;
            let names: Vec<String> = clients_guard.keys().cloned().collect();

            let msg = format!("Online: {}", names.join(", ")).into_bytes();
            let _ = tx.try_send(msg.clone());
        }
        "/quit" => {
            let _ = tx.try_send(b"Goodbye!".into());
        }
        _ if cmd.starts_with("/nick ") => {
            let new_name = cmd.trim_start_matches("/nick ").trim();
            if new_name.is_empty(){
                let _ = tx.try_send(b"Usage: /nick <name>".into());
                return ;
            }

            let mut clients_guard = clients.lock().await;
            if clients_guard.contains_key(new_name) {
                let _ = tx.try_send(b"Name already taken".into());
                return;
            }

            let old_name = username.to_string();
            
            // Remove old entry and add new one
            if let Some(sender) = clients_guard.remove(username) {
                clients_guard.insert(new_name.to_string(), sender);
            }

            drop(clients_guard);

            let msg = format!(
                "*** {} is now known as {} ***",
                   old_name, new_name
            );

            broadcast(clients, msg).await;
        }
        _ => {
            let  _ = tx.try_send(b"unknown command".into());
        }
    }
}

async fn broadcast(
    clients: &Clients,
    text:String
){  
    let msg = text.into_bytes();

    let senders: Vec<mpsc::Sender<Vec<u8>>> = {
        let client_guard = clients.lock().await;
        client_guard.values().cloned().collect()
    };

    for tx in senders {
        let _ = tx.try_send(msg.clone());
    }

}