use notify::{
    event::ModifyKind,
    recommended_watcher, 
    Event, 
    RecursiveMode, 
    Watcher,
};

use std::{
    fs::File, io::{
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

use serde::Serialize;

#[derive(Serialize)]
struct WebhookPayload<'a> {
    content: &'a str,
}

fn main() {
    let client = Client::new();

    let webhook_url = "";

    let (tx, rx) = channel();
    let mut watcher = recommended_watcher(tx).unwrap();
    watcher.watch(Path::new("./test.log"), RecursiveMode::NonRecursive).unwrap();

    let file = File::open("./test.log").unwrap();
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
                        let _ = client.post(webhook_url)
                            .json(&WebhookPayload { content: &buf.drain(..end).collect::<String>() })
                            .send();
                        thread::sleep(Duration::from_secs(1));
                    }
                },
                _ => {},
            }
            Err(e) => println!("watch error: {:?}", e),
        }
    }   
}