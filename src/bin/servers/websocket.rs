use std::{collections::HashMap, sync::Arc};

use tokio::{net::{TcpListener}, sync::{Mutex, mpsc}};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};

type Clients = Arc<Mutex<HashMap<String, mpsc::Sender<Message>>>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>>{
    let listener = TcpListener::bind("127.0.0.1:8000").await?;
    println!("websocket server running on 127.0.0.1:8000/");

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));
 
    loop {
        let (socket, addr) = listener.accept().await?;
        println!("new connection from : {}", addr);

        let clients_clone = clients.clone();

        tokio::spawn(async move {
            handle_ws(socket, clients_clone).await;
        });
    }
}

async fn handle_ws(
    stream: tokio::net::TcpStream,
    clients: Clients
) {
    let ws = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(_) => return,
    };
    let (mut ws_tx, mut ws_rx) = ws.split();

    let username = match ws_rx.next().await {
        Some(Ok(Message::Text(name))) if !name.trim().is_empty() => name,
        _ => return
    };

    let (tx, mut rx) = mpsc::channel::<Message>(32);

    // register client
    {
        let mut client_guards = clients.lock().await;
        client_guards.insert(username.to_string(), tx.clone());
    }

    broadcast(&clients, format!("*** {} joined ***", username)).await;
    
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    while let Some(msg) = ws_rx.next().await {
        let text = match msg {
            Ok(Message::Text(text)) => text,
            Ok(Message::Close(_)) => break,
            _ => continue
        };

        // Commands
        if text.starts_with('/') {
            let text_str = text.to_string();
            if text_str.starts_with("/dm") {
                dm_message(text_str, &username, &clients, &tx).await;
            } else {
                let should_quit = text_str == "/quit";
                handle_command(text_str, &username, &clients, &tx).await;
                if should_quit {
                    break;
                }
            }
            continue;
        }
        let out = format!("{}: {}", username, text);
        broadcast(&clients, out).await;
    }

    // clean up
    let  mut guard = clients.lock().await;
    guard.remove(username.as_str());

    broadcast(&clients,  format!("*** {} left ***", username)).await;
    writer_task.abort();
}

async fn dm_message(
    text: String,
    username: &str,
    clients: &Clients,
    tx: &mpsc::Sender<Message>
){  
    let name_plus_mess = text.trim_start_matches("/dm ").trim();
    
    let mut parts = name_plus_mess.splitn(2,' ');
    let to_username = match parts.next() {
        Some(u) if !u.is_empty() => u,
        _ => {
            let _ = tx.send(Message::Text("Usage: /dm <username> <message>".into())).await;
            return ;
        }
    };

    let msg = match parts.next() {
        Some(m) if !m.is_empty() => m,
        _ => {
            let _ = tx.send(Message::Text("Usage: /dm <username> <message>".into())).await;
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
            let dm_msg = Message::Text(to_receiver.into());

            match receiver.try_send(dm_msg) {
                Ok(_) => {
                    let _ = tx.send(Message::Text("DM delivered".into())).await;
                }
                Err(_) => {
                    let _ = tx.send(Message::Text("DM dropped: receiver is busy".into())).await;
                }
            }
        }
        None => {
            let _ = tx.send(Message::Text("Receiver username not found".into())).await;
        }
    }
}

async fn handle_command(
    cmd: String,
    username: &str,
    clients: &Clients,
    tx: &mpsc::Sender<Message>
){
    match cmd.as_str() {
        "/who" => {
            let clients_guard = clients.lock().await;
            let names: Vec<String> = clients_guard.keys().cloned().collect();

            let msg = format!("Online: {}", names.join(", "));
            let _ = tx.send(Message::Text(msg.into())).await;
        }
        "/quit" => {
            let _ = tx.send(Message::Text("Goodbye!".into())).await;
        }
        _ if cmd.starts_with("/nick ") => {
            let new_name = cmd.trim_start_matches("/nick ").trim();
            if new_name.is_empty(){
                let _ = tx.send(Message::Text("Usage: /nick <name>".into())).await;
                return ;
            }

            let mut clients_guard = clients.lock().await;
            if clients_guard.contains_key(new_name) {
                let _ = tx.send(Message::Text("Name already taken".into())).await;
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
            let  _ = tx.send(Message::Text("unknown command".into())).await;
        }
    }
}

async fn broadcast(
    clients: &Clients,
    text: String,
) {
    let msg = Message::Text(text.into());

    // copy senders first
    let senders: Vec<mpsc::Sender<Message>> = {
        let guard = clients.lock().await;
        guard.values().cloned().collect()
    };

    // send without holding lock
    for tx in senders {
        let _ = tx.try_send(msg.clone());
    }
}

