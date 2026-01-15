use std::sync::Arc;

use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}, sync::{Mutex, mpsc}};


// type Clients = Arc<Mutex<Vec<OwnedWriteHalf>>>;
type Clients = Arc<Mutex<Vec<mpsc::Sender<Vec<u8>>>>>;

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

    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(32);
    clients.lock().await.push(tx.clone());

    let mut buf = [0u8; 1024];

    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if writer.write_all(&msg).await.is_err() {
                break;
            }
        }
    });


    loop {
        let n = match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break
        };
        let msg = buf[..n].to_vec();

        let clients_guard = clients.lock().await;
        for clients in clients_guard.iter() {
            let _ = clients.send(msg.clone()).await;
        }
    }

    clients.lock().await.retain(|c| !c.same_channel(&tx));

    write_task.abort();
    println!("Client disconnected");
}