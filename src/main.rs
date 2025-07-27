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

fn main() -> notify::Result<()> {
    let (tx, rx) = channel();
    let mut watcher = recommended_watcher(tx)?;
    watcher.watch(Path::new("./test.log"), RecursiveMode::NonRecursive)?;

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
                        print!("{}", buf.drain(..end).collect::<String>());
                        thread::sleep(Duration::from_secs(1));
                    }
                },
                _ => {},
            }
            Err(e) => println!("watch error: {:?}", e),
        }
    }   
}