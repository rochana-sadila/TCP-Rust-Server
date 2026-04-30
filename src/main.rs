#![allow(dead_code, unused)]
use axum::{
    response::Html,
    routing::get,
    Router,
};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tracing::info;

#[derive(Debug, Clone)]
struct AgentConn {
    sender: mpsc::Sender<Vec<u8>>,
    connected_at: chrono::DateTime<chrono::Utc>,
    device_id: String,
}

#[derive(Deserialize)]
struct Handshake {
    gateway_id: Option<String>,
    device_id: Option<String>,
    secret: String,
    devices: Option<Vec<String>>,
}

impl Handshake {
    fn id(&self) -> String {
        self.gateway_id
            .clone()
            .or_else(|| self.device_id.clone())
            .unwrap_or_else(|| "unknown".to_string())
    }
}

#[derive(Serialize)]
struct DeviceInfo {
    device_id: String,
    connected_at: chrono::DateTime<chrono::Utc>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt::init();

    let state: Arc<DashMap<String, AgentConn>> = Arc::new(DashMap::new());

    let agent_state = state.clone();
    let public_state = state.clone();
    let admin_state = state.clone();

    // Agent listener on port 7000
    let agent_handle = tokio::spawn(async move {
        if let Err(e) = agent_listener(agent_state).await {
            eprintln!("Agent listener error: {}", e);
        }
    });

    // Public listener on port 8081 (use 443 in production with sudo)
    let public_handle = tokio::spawn(async move {
        if let Err(e) = public_listener(public_state).await {
            eprintln!("Public listener error: {}", e);
        }
    });

    // Admin API on port 8080
    let admin_handle = tokio::spawn(async move {
        if let Err(e) = admin_api(admin_state).await {
            eprintln!("Admin API error: {}", e);
        }
    });

    // Wait for Ctrl+C
    tokio::signal::ctrl_c().await?;
    info!("Shutting down...");

    // Wait for all tasks to complete
    let _ = tokio::join!(agent_handle, public_handle, admin_handle);

    Ok(())
}

// ── AGENT LISTENER ────────────────────────────────────────────────────────────

async fn agent_listener(
    state: Arc<DashMap<String, AgentConn>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("0.0.0.0:7000").await?;
    info!("Agent listener started on port 7000");

    loop {
        let (stream, addr) = listener.accept().await?;
        info!("Incoming agent connection from {}", addr);
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_agent_connection(stream, state).await {
                eprintln!("Agent connection error: {}", e);
            }
        });
    }
}

async fn handle_agent_connection(
    stream: TcpStream,
    state: Arc<DashMap<String, AgentConn>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (read_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // ── Step 1: read handshake line ──────────────────────────────────────────
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;

    if n == 0 {
        return Err("Connection closed before handshake".into());
    }

    let line = line.trim().to_string();
    eprintln!("DEBUG raw handshake line: '{}'", line);

    // ── Step 2: parse handshake ───────────────────────────────────────────────
    let handshake: Handshake = match serde_json::from_str(&line) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("PARSE ERROR: {} — raw line was: '{}'", e, line);
            writer
                .write_all(b"{\"status\":\"error\",\"reason\":\"bad handshake\"}\n")
                .await?;
            return Err(e.into());
        }
    };

    let device_id = handshake.id();
    info!("Agent {} connected", device_id);

    // log registered devices if gateway
    if let Some(devices) = &handshake.devices {
        info!("Gateway {} manages devices: {:?}", device_id, devices);
    }

    // ── Step 3: store in state ────────────────────────────────────────────────
    let (sender, _receiver) = mpsc::channel::<Vec<u8>>(100);
    state.insert(
        device_id.clone(),
        AgentConn {
            sender,
            connected_at: chrono::Utc::now(),
            device_id: device_id.clone(),
        },
    );

    // ── Step 4: send ok ───────────────────────────────────────────────────────
    let response = format!("{}\n", serde_json::json!({ "status": "ok" }));
    writer.write_all(response.as_bytes()).await?;
    info!("Handshake ok sent to {}", device_id);

    // ── Step 5: keepalive loop ────────────────────────────────────────────────
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;

        if n == 0 {
            info!("Agent {} disconnected", device_id);
            state.remove(&device_id);
            return Ok(());
        }

        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        eprintln!("DEBUG message from {}: '{}'", device_id, line);

        if let Ok(msg) = serde_json::from_str::<serde_json::Value>(&line) {
            if msg["type"] == "ping" {
                writer.write_all(b"{\"type\":\"pong\"}\n").await?;
                info!("Pong sent to {}", device_id);
            }
        }
    }
}

// ── PUBLIC LISTENER ───────────────────────────────────────────────────────────

async fn public_listener(
    state: Arc<DashMap<String, AgentConn>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("0.0.0.0:8081").await?;
    info!("Public listener started on port 8081");

    loop {
        let (stream, _) = listener.accept().await?;
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_public_request(stream, state).await {
                eprintln!("Public connection error: {}", e);
            }
        });
    }
}

async fn handle_public_request(
    mut stream: TcpStream,
    state: Arc<DashMap<String, AgentConn>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await?;
    let request = String::from_utf8_lossy(&buf[..n]);

    let device_id = if let Some(host_line) = request
        .lines()
        .find(|l| l.to_lowercase().starts_with("host:"))
    {
        let host = host_line
            .splitn(2, ':')
            .nth(1)
            .unwrap_or("")
            .trim()
            .split(':')
            .next()
            .unwrap_or("")
            .to_string();

        host.split('.').next().unwrap_or("").to_string()
    } else {
        String::new()
    };

    if device_id.is_empty() {
        stream
            .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\nMissing Host header")
            .await?;
        return Ok(());
    }

    if state.contains_key(&device_id) {
        info!("Routing public request to device {}", device_id);
        let body = format!("Connected to device: {}", device_id);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).await?;
    } else {
        info!("Device {} not found", device_id);
        let body = format!("Device not found: {}", device_id);
        let response = format!(
            "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).await?;
    }

    Ok(())
}

// ── ADMIN API ─────────────────────────────────────────────────────────────────

async fn admin_api(
    state: Arc<DashMap<String, AgentConn>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let app = Router::new()
        .route(
            "/api/devices",
            get({
                let state = state.clone();
                move || {
                    let state = state.clone();
                    async move {
                        let devices: Vec<DeviceInfo> = state
                            .iter()
                            .map(|entry| DeviceInfo {
                                device_id: entry.device_id.clone(),
                                connected_at: entry.connected_at,
                            })
                            .collect();
                        let json = serde_json::to_string(&devices).unwrap();
                        Html(json)
                    }
                }
            }),
        )
        .route("/healthz", get(|| async { "OK" }));

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    info!("Admin API server started on port 8080");

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}