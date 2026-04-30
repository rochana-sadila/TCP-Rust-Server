use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration};
use tokio::signal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Connect to the agent listener on port 7000
    let mut stream = TcpStream::connect("127.0.0.1:7000").await?;
    
    // Send handshake
    let handshake = serde_json::json!({
        "device_id": "test-device-001",
        "secret": "test-secret"
    });
    
    let handshake_str = handshake.to_string();
    println!("Sending handshake: {}", handshake_str);
    
    // Send the handshake to the server
    stream.write_all(handshake_str.as_bytes()).await?;
    
    // Read the response
    let mut buffer = vec![0u8; 1024];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buffer)).await??;
    let response = String::from_utf8_lossy(&buffer[..n]);
    println!("Received response: {}", response);
    
    // Create a Ctrl+C signal handler
    let ctrl_c = signal::ctrl_c();
    tokio::pin!(ctrl_c);
    
    // Send ping messages to keep connection alive
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(5)) => {
                // Send ping
                let ping = serde_json::json!({"type": "ping"});
                let ping_str = ping.to_string();
                println!("Sending ping: {}", ping_str);
                if let Err(e) = stream.write_all(ping_str.as_bytes()).await {
                    eprintln!("Error sending ping: {}", e);
                    break;
                }
                
                // Read pong response with timeout
                let mut buffer = vec![0u8; 1024];
                match timeout(Duration::from_secs(5), stream.read(&mut buffer)).await {
                    Ok(Ok(n)) => {
                        let response = String::from_utf8_lossy(&buffer[..n]);
                        println!("Received response: {}", response);
                    }
                    Ok(Err(e)) => {
                        eprintln!("Error reading response: {}", e);
                        break;
                    }
                    Err(_) => {
                        eprintln!("Timeout reading response");
                        break;
                    }
                }
            }
            _ = &mut ctrl_c => {
                println!("Received Ctrl+C, shutting down gracefully...");
                break;
            }
        }
    }
    println!("Test client shutting down gracefully");
    Ok(())
}