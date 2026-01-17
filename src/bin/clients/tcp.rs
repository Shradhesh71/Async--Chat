use tokio::{io::{AsyncBufReadExt, AsyncWriteExt, BufReader, AsyncReadExt}, net::TcpStream};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect("127.0.0.1:8000").await?;
    println!("Connected to server");

    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // send username
    print!("Enter username: ");
    use std::io::{self, Write};
    io::stdout().flush()?;
    let mut username = String::new();
    io::stdin().read_line(&mut username)?;
    writer.write_all(username.as_bytes()).await?;

    // szpawn task to read from server
    let read_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 1024];
        loop {
            match reader.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    print!("{}", String::from_utf8_lossy(&buf[..n]));
                    use std::io::{self, Write};
                    io::stdout().flush().unwrap();
                }
                Err(_) => break,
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
                if line.trim() == "/quit" {
                    writer.write_all(line.as_bytes()).await?;
                    break;
                }
                writer.write_all(line.as_bytes()).await?;
            }
            Err(_) => break,
        }
    }

    read_task.abort();
    println!("\nDisconnected");
    Ok(())
}