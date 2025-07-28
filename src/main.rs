use notify::{
    event::ModifyKind,
    recommended_watcher, 
    Event, 
    EventKind,
    RecursiveMode, 
    Watcher,
};

use std::{
    error::Error, fs::{read_to_string, File}, io::{
        BufRead, BufReader, Read, Seek, SeekFrom
    }, path::Path, sync::mpsc::channel, thread, time::Duration
};

use reqwest::blocking::Client;

use serde::{Deserialize, Serialize};

#[derive(Serialize)]
pub struct WebhookPayload<'a> {
    pub content: &'a str,
    pub username: &'a str,
    pub avatar_url: &'a str,
}

#[derive(Deserialize)]
pub struct Config {
    pub servers: Vec<Server>,
}

impl Config {
    pub fn from(path: &str) -> Result<Self, Box<dyn Error>> {
        let data = read_to_string(path)?;
        let config = serde_json::from_str(&data)?;
        Ok(config)
    }
}

#[derive(Deserialize)]
pub struct Server {
    pub name: String,
    pub path: String,
    pub avatar_url: String,
    pub log_webhook_url: String,
    pub chat_webhook_url: String,
}

#[tokio::main]
async fn main() {
    let config = match Config::from("config.json") {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Error reading config: {}", e);
            return;
        }
    };

    let _ = config.servers.into_iter().map(|server| {
        tokio::spawn(main_loop(server))
    }).collect::<Vec<_>>();
}

async fn main_loop(server: Server) {
    let client = Client::new();

    let (tx, rx) = channel();

    let mut watcher = match recommended_watcher(tx) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("Error creating watcher: {}", e);
            return;
        }
    };

    if let Err(e) = watcher.watch(Path::new(&server.path), RecursiveMode::NonRecursive) {
        eprintln!("Error setting up watcher: {}", e);
        return;
    }

    let file = match File::open(&server.path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("Error opening log file: {}", e);
            return;
        }
    };
    
    let mut reader = BufReader::new(file);
    reader.seek(SeekFrom::End(0)).unwrap();

    let mut buf = String::new();

    loop {
        match rx.recv() {
            Ok(event_result) => match event_result {
                Ok(Event { kind: EventKind::Modify(ModifyKind::Data(_)), .. }) => {
                    reader.read_to_string(&mut buf).unwrap();

                    while buf.len() > 0 {
                        let end = buf.len().min(2000);
                        
                        match client.post(&server.log_webhook_url)
                            .json(&WebhookPayload { content: &buf.drain(..end).collect::<String>(), username: &server.name, avatar_url: &server.avatar_url })
                            .send() {
                            Ok(response) => {
                                if response.status().is_client_error() || response.status().is_server_error() {
                                    eprintln!("Failed to send message: {}", response.status());
                                }
                            },
                            Err(e) => eprintln!("Error sending message: {}", e),
                        }
                        thread::sleep(Duration::from_secs(1));
                    }
                },
                _ => {},
            }
            Err(e) => println!("watch error: {:?}", e),
        }
    }   
}