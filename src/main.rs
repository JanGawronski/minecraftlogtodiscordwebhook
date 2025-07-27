use notify::{
    event::ModifyKind,
    recommended_watcher, 
    Event, 
    RecursiveMode, 
    Watcher,
};

use std::{
    fs::File, 
    io::{
        BufReader,
        Read,
        Seek, 
        SeekFrom
    }, 
    thread,
    path::Path,
    sync::mpsc::channel,
    time::Duration,
};

use reqwest::blocking::Client;

use clap::{
    Arg,
    Command,
};

use serde::Serialize;

#[derive(Serialize)]
struct WebhookPayload<'a> {
    content: &'a str,
    username: Option<&'a String>,
    avatar_url: Option<&'a String>,
}

fn main() {
    let matches = Command::new("Log to Discord webhook")
        .about("Monitors a log file and sends updates to a Discord webhook")
        .arg(Arg::new("log_file")
            .required(true)
            .help("The log file to monitor for changes"))
        .arg(Arg::new("webhook_url")
            .required(true)
            .help("The Discord webhook URL to send messages to"))
        .arg(Arg::new("username")
            .short('u')
            .long("username")
            .value_name("USERNAME")
            .help("The username to use for the webhook message"))
        .arg(Arg::new("avatar_url")
            .short('a')
            .long("avatar-url")
            .value_name("AVATAR_URL")
            .help("The avatar URL to use for the webhook message"))
        .get_matches();
    
    let log_file: &String = matches.get_one("log_file").expect("log_file argument is required");
    let webhook_url: &String = matches.get_one("webhook_url").expect("webhook_url argument is required");
    let username: Option<&String> = matches.get_one("username");
    let avatar_url: Option<&String> = matches.get_one("avatar_url");

    let client = Client::new();

    let (tx, rx) = channel();

    let mut watcher = match recommended_watcher(tx) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("Error creating watcher: {}", e);
            return;
        }
    };

    match watcher.watch(Path::new(log_file), RecursiveMode::NonRecursive) {
        Ok(_) => {},
        Err(e) => {
            eprintln!("Error setting up watcher: {}", e);
            return;
        }
    }

    let file = match File::open(log_file) {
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
                Ok(Event { kind: notify::EventKind::Modify(ModifyKind::Data(_)), .. }) => {
                    reader.read_to_string(&mut buf).unwrap();

                    while buf.len() > 0 {
                        let end = buf.len().min(2000);
                        
                        match client.post(webhook_url)
                            .json(&WebhookPayload { content: &buf.drain(..end).collect::<String>(), username: username, avatar_url: avatar_url })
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