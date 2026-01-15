use std::sync::Arc;

use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}, sync::{Mutex, mpsc}};

#[derive(Clone)]
struct Client {
    username: String,
    tx: mpsc::Sender<Vec<u8>>,
}

const DM_CHUNK_SIZE: usize = 64; // bytes

// type Clients = Arc<Mutex<Vec<OwnedWriteHalf>>>;
type Clients = Arc<Mutex<Vec<Client>>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>>{
    let listener = TcpListener::bind("127.0.0.1:8000").await?;
    println!("Chat server running on 127.0.0.1:8000/");

    let clients: Clients = Arc::new(Mutex::new(Vec::new()));
 
    loop {
        let (socket, addr) = listener.accept().await?;
        println!("addr: {}", addr);

        let clients_clone = clients.clone();

        tokio::spawn(async move {
            handle_client(socket, clients_clone).await;
        });
    }
}

async fn handle_client(socket: TcpStream, clients: Clients) {
    let (mut reader, mut writer) = socket.into_split();
    let mut buf = [0u8; 1024];

    // read username (handshake)
    let n = match reader.read(&mut buf).await {
        Ok(0) | Err(_) => return,
        Ok(n) => n
    };

    let username = String::from_utf8_lossy(&buf[..n]).trim().to_string();
    if username.is_empty() {
        return;
    }

    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(32); 
    
    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if writer.write_all(&msg).await.is_err() {
                break;
            }
        }
    });

    let client = Client{
        username :username.clone(),
        tx:tx.clone()
    };
    {
        let mut clients = clients.lock().await;
        clients.push(client);
    }

    let join_msg = format!("*** {} joined the chat ***\n", username);
    broadcast(&clients,join_msg.into_bytes()).await;

    loop {
        let n = match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break
        };

        let text = String::from_utf8_lossy(&buf[..n]).trim().to_string();
        if text.is_empty() {
            continue;
        }

        if text.starts_with("/") {
            handle_command(text, &username, &clients, &tx).await;
            continue;
        }

        if text == "/quit" {
            break;
        }

        if text.starts_with("/dm") {
            dm_message(text, &username, &clients, &tx).await;
            continue;
        }

        let msg = format!("{}: {}\n", username, text);
        broadcast(&clients, msg.into_bytes()).await;
    }

    {
        let mut clients = clients.lock().await;
        clients.retain(|c| c.username != username);
    }

    let leave_msg = format!("*** {} left the chat ***\n", username);
    broadcast(&clients, leave_msg.into_bytes()).await;

    write_task.abort();
    println!("Client disconnected");
}

async fn dm_message(
    text: String,
    username: &String,
    clients: &Clients,
    tx: &mpsc::Sender<Vec<u8>>
){  
    let name_plus_mess = text.trim_start_matches("/dm ").trim();
    
    let mut parts = name_plus_mess.splitn(2,' ');
    let to_username = match parts.next() {
        Some(u) if !u.is_empty() => u,
        _ => {
            let _ =tx.send(b"Usage: /dm <username> <message>\n".to_vec()).await;
            return ;
        }
    };

    let msg = match parts.next() {
        Some(m) if !m.is_empty() => m,
        _ => {
            let _ = tx.send(b"Usage: /dm <username> <message>\n".to_vec()).await;
            return ;
        }
    };

    let recv_tx = {
        let clients_guard = clients.lock().await;
        clients_guard
            .iter()
            .find(|c| c.username == to_username)
            .map(|c| c.tx.clone())
    };
    
    match recv_tx {
         Some(receiver) => {
            let to_receiver =
                format!("[DM from {}]: {}\n", username, msg);
            let chunks = chunk_message(&to_receiver);

            let mut sent_chunks = 0;

            for chunk in chunks{
                match receiver.try_send(chunk) {
                    Ok(_) => sent_chunks +=1,
                    Err(_) => break
                }
            }
            
            if sent_chunks == 0 {
                let _ = tx
                    .send(b"DM dropped: receiver is busy\n".to_vec())
                    .await;
            } else {
                let info = format!(
                    "DM delivered partially ({} chunks)\n",
                    sent_chunks
                );
                let _ = tx.send(info.into_bytes()).await;
            }
            // let to_sender =
            //     format!("[DM to {}]: {}\n", to_username, msg);

            // let _ = receiver.send(to_receiver.into_bytes()).await;
            // let _ = tx.send(to_sender.into_bytes()).await;
        }
        None => {
            let _ = tx.send(b"Receiver username not found\n".to_vec()).await;
        }
    }
}

async fn handle_command(
    cmd: String,
    username: &String,
    clients: &Clients,
    tx: &mpsc::Sender<Vec<u8>>
){
    match cmd.as_str() {
        "/who" => {
            let clients_guard = clients.lock().await;
            let names: Vec<String> = clients_guard.iter().map(|c|c.username.clone()).collect();

            let msg = format!("Online: {}\n",names.join(", "));
            let _ = tx.send(msg.into_bytes()).await;
        }
        "/quit" => {
            let _ = tx.send(b"Goodbye!\n".to_vec()).await;
        }
        _ if cmd.starts_with("/nick ") => {
            let new_name = cmd.trim_start_matches("/nick ").trim();
            if new_name.is_empty(){
                let _ = tx.send(b"Usage: /nick <name>\n".to_vec()).await;
                return ;
            }

            let mut clients_guard = clients.lock().await;
            if clients_guard.iter().any(|c| c.username == new_name) {
                let _ = tx.send(b"Name already taken\n".to_vec()).await;
                return;
            }

            let old_name = username.clone();

            for c in clients_guard.iter_mut() {
                if c.tx.same_channel(tx) {
                    c.username = new_name.to_string();
                }
            }

            drop(clients_guard);

            let msg = format!(
                "*** {} is now known as {} ***\n",
                   old_name, new_name
            );

            broadcast(clients, msg.into_bytes()).await;
        }
        _ => {
            let  _ = tx.send(b"unknow command\n".to_vec()).await;
        }
    }
}

async fn broadcast(clients: &Clients, msg: Vec<u8>) {
    let clients_guard = clients.lock().await;
    for client in clients_guard.iter() {
        let _ = client.tx.send(msg.clone()).await;
    }
}

fn chunk_message(msg: &str) -> Vec<Vec<u8>> {
    msg.as_bytes()
        .chunks(DM_CHUNK_SIZE)
        .map(|c| c.to_vec())
        .collect()
}