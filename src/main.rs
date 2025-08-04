use notify::{
    event::ModifyKind,
    recommended_watcher, 
    Event, 
    EventKind,
    RecursiveMode, 
    Watcher,
};

use std::{
    error::Error,
    fs::{
        read_to_string,
        File
    }, 
    io::{
        BufReader,
        Read,
        Seek,
        SeekFrom
    },
    path::Path,
    sync::mpsc::channel,
    time::Duration,
};

use reqwest::Client;

use regex::Regex;

use tokio::time::sleep;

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
            eprintln!("Error reading config: {:?}", e);
            return;
        }
    };

    let handles = config.servers.into_iter()
        .map(|server| tokio::spawn(main_loop(server)))
        .collect::<Vec<_>>();

    for handle in handles {
        let _ = handle.await;
    }
}

async fn main_loop(server: Server) {
    let client = Client::new();

    let regex = Regex::new(r"<(?P<nick>.+?)>(?P<message>[^\n]*)").expect("Failed to compile regex");

    let (tx, rx) = channel();

    let mut watcher = match recommended_watcher(tx) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("Error creating watcher: {:?}", e);
            return;
        }
    };

    if let Err(e) = watcher.watch(Path::new(&server.path), RecursiveMode::NonRecursive) {
        eprintln!("Error setting up watcher: {:?}", e);
        return;
    }

    let file = match File::open(&server.path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("Error opening log file: {:?}", e);
            return;
        }
    };
    
    let mut reader = BufReader::new(file);

    if let Err(e) = reader.seek(SeekFrom::End(0)) {
        eprintln!("Error seeking to end of log file: {:?}", e);
        return;
    }

    loop {
        match rx.recv() {
            Ok(event_result) => match event_result {
                Ok(Event { kind: EventKind::Modify(ModifyKind::Data(_)), .. }) => {
                    let mut buf = String::new();
                    reader.read_to_string(&mut buf).unwrap();

                    for caps in regex.captures_iter(&buf) {
                        let nick = &caps["nick"];
                        let message = &caps["message"].trim();

                        match client.post(&server.chat_webhook_url)
                            .json(&WebhookPayload { content: &message, username: &nick, avatar_url: format!("https://www.mc-heads.net/avatar/{}", &nick).as_str() })
                            .send()
                            .await {
                            Ok(response) => {
                                if response.status().is_client_error() || response.status().is_server_error() {
                                    eprintln!("Failed to send message: {:?}", response.status());
                                }
                            },
                            Err(e) => eprintln!("Error sending message: {:?}", e),
                        }
                        sleep(Duration::from_millis(500)).await;
                    }

                    while buf.len() > 0 {
                        let end = buf.len().min(2000);
                        
                        match client.post(&server.log_webhook_url)
                            .json(&WebhookPayload { content: &buf.drain(..end).collect::<String>(), username: &server.name, avatar_url: &server.avatar_url })
                            .send()
                            .await {
                            Ok(response) => {
                                if response.status().is_client_error() || response.status().is_server_error() {
                                    eprintln!("Failed to send message: {:?}", response.status());
                                }
                            },
                            Err(e) => eprintln!("Error sending message: {:?}", e),
                        }
                        sleep(Duration::from_millis(500)).await;
                    }
                },
                Ok(Event { kind: EventKind::Modify(ModifyKind::Metadata(_)), .. }) => {
                    if let Err(e) = watcher.unwatch(Path::new(&server.path)) {
                        eprintln!("Error handling deleted file: {:?}", e);
                        return;
                    }               

                    if let Err(e) = watcher.watch(Path::new(&server.path), RecursiveMode::NonRecursive) {
                        eprintln!("Error setting up watcher: {:?}", e);
                        return;
                    }

                    let file = match File::open(&server.path) {
                        Ok(f) => f,
                        Err(e) => {
                            eprintln!("Error opening log file: {:?}", e);
                            return;
                        }
                    };
                        
                    reader = BufReader::new(file);

                    if let Err(e) = reader.seek(SeekFrom::End(0)) {
                        eprintln!("Error seeking to end of log file: {:?}", e);
                        return;
                    }
                },
                _ => {},
            }
            Err(e) => eprintln!("watch error: {:?}", e),
        }
    }   
}