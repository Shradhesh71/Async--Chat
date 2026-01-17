use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (ws_stream, _) = connect_async("ws://127.0.0.1:8000").await?;
    println!("Connected to WebSocket server");

    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    // send username
    print!("Enter username: ");
    use std::io::{self, Write};
    io::stdout().flush()?;
    let mut username = String::new();
    io::stdin().read_line(&mut username)?;
    ws_tx.send(Message::Text(username.trim().into())).await?;

    // spawn task to read from server
    let read_task = tokio::spawn(async move {
        while let Some(msg) = ws_rx.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    println!("{}", text);
                }
                Ok(Message::Close(_)) => break,
                _ => {}
            }
        }
    });

    // read from stdin and send to server
    let stdin = tokio::io::stdin();
    let mut stdin = BufReader::new(stdin);
    let mut line = String::new();

    loop {
        line.clear();
        match stdin.read_line(&mut line).await {
            Ok(0) => break,
            Ok(_) => {
                let text = line.trim().to_string();
                if text == "/quit" {
                    ws_tx.send(Message::Text(text.into())).await?;
                    break;
                }
                ws_tx.send(Message::Text(text.into())).await?;
            }
            Err(_) => break,
        }
    }

    ws_tx.send(Message::Close(None)).await?;
    read_task.abort();
    println!("\nDisconnected");
    Ok(())
}
