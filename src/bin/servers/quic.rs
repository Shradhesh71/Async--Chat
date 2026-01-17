use std::{collections::HashMap, sync::Arc};

use quinn::{Connection, Endpoint, ServerConfig};
use rcgen::generate_simple_self_signed;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::{io::{AsyncRead, AsyncReadExt, AsyncWriteExt}, sync::{Mutex, mpsc}};

type Clients = Arc<Mutex<HashMap<String, mpsc::Sender<Vec<u8>>>>>;

#[tokio::main]
async fn main(){
    let endpoint = make_server();
    println!("QUIC chat server runing on 127.0.0.0:8000");

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    while let Some(conn) = endpoint.accept().await {
        let clients = clients.clone();

        tokio::spawn(async move {
            let connection = match conn.await {
                Ok(c) => c,
                Err(_) => return
            };
            println!("new addr is connect: {:?}",connection.remote_address());

            handle_quic(connection,clients).await;
        });
    }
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

async  fn handle_quic(conn: Connection, clients: Clients){
    let (mut send, mut revc) = match conn.accept_bi().await {
        Ok(s)=>s,
        Err(_)=>return 
    };

    // username
    let mut username = match  read_frame(&mut revc).await  {
        Ok(u)=>String::from_utf8_lossy(&u).to_string(),
        Err(_) =>return 
    };

    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(32);

    {
        clients.lock().await.insert(username.to_string(), tx.clone());
    }
    broadcast(&clients, format!("*** {} joined ***", username)).await;

    let write_task   = tokio::spawn(async move {
        while let Some(data) = rx.recv().await {
            let _= write_frame(&mut send, &data).await;
        }
    });

    loop {
        let data = match read_frame(&mut revc).await {
          Ok(d)=>d,
          Err(_)=>break  
        };

        let text = String::from_utf8_lossy(&data).to_string();

        if text.starts_with("/") {
            let text_str = text.to_string();
            if text_str.starts_with("/dm "){
                dm_message(text_str, &username, &clients, &tx).await;
            }else {
                let should_quit = text_str == "/quit";
                if let Some(new_name) = handle_command(text_str, &username, &clients, &tx).await {
                    username = new_name;
                }
                if should_quit {
                    break;
                }
            }
            continue;
        }

        let out = format!("{}: {}",username,text);
        broadcast(&clients, out).await;
    }

    {
        clients.lock().await.remove(username.as_str());
    }
    broadcast(&clients, format!("*** {} left ***", username)).await;

    write_task.abort();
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
) -> Option<String> {
    match cmd.as_str() {
        "/who" => {
            let clients_guard = clients.lock().await;
            let names: Vec<String> = clients_guard.keys().cloned().collect();

            let msg = format!("Online: {}", names.join(", ")).into_bytes();
            let _ = tx.try_send(msg.clone());
            None
        }
        "/quit" => {
            let _ = tx.try_send(b"Goodbye!".into());
            None
        }
        _ if cmd.starts_with("/nick ") => {
            let new_name = cmd.trim_start_matches("/nick ").trim();
            if new_name.is_empty(){
                let _ = tx.try_send(b"Usage: /nick <name>".into());
                return None;
            }

            let mut clients_guard = clients.lock().await;
            if clients_guard.contains_key(new_name) {
                let _ = tx.try_send(b"Name already taken".into());
                return None;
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
            
            // return the new username
            Some(new_name.to_string())
        }
        _ => {
            let  _ = tx.try_send(b"unknown command".into());
            None
        }
    }
}


async fn read_frame<R: AsyncRead + Unpin> (
    r: &mut R
) -> std::io::Result<Vec<u8>>{
    let len = r.read_u32().await?;
    let mut buf = vec![0;len as usize];
    r.read_exact(&mut buf).await?;
    Ok(buf)
}

async  fn write_frame<W: AsyncWriteExt + Unpin>(
    w:&mut W,
    data: &[u8]
)-> std::io::Result<()>{
    let _ = w.write_u32(data.len() as u32).await;
    w.write_all(data).await?;
    Ok(())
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