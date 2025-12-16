use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use futures_util::{StreamExt, SinkExt};
use crossterm::event::{read, Event, KeyCode};
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("0.0.0.0:9001").await.unwrap();
    println!("WebSocket server on ws://localhost:9001");

    let (tx, _) = broadcast::channel::<Vec<u8>>(16);

    // --- Keypress thread ---
    let tx_key = tx.clone();
    std::thread::spawn(move || {
        println!("Press any key to send empty audio frame");
        loop {
            if let Event::Key(e) = read().unwrap() {
                if e.code != KeyCode::Null {
                    println!("➡️ Sending empty frame");
                    let _ = tx_key.send(vec![]);
                }
            }
        }
    });

    while let Ok((stream, _)) = listener.accept().await {
        let tx_client = tx.clone();
        tokio::spawn(async move {
            let ws = accept_async(stream).await.unwrap();
            let (mut write, mut read) = ws.split();
            let mut rx = tx_client.subscribe();

            loop {
                tokio::select! {
                    Some(Ok(msg)) = read.next() => {
                        if msg.is_binary() {
                            println!("⬅️ Received PCM frame: {} bytes", msg.into_data().len());
                        }
                    }
                    Ok(frame) = rx.recv() => {
                        write.send(tokio_tungstenite::tungstenite::Message::Binary(frame)).await.unwrap();
                    }
                }
            }
        });
    }
}