use std::{
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{fs, io::AsyncWriteExt, net::UnixStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // let target_path = PathBuf::from("../uds_recv/rust_stream.sock");
    // let files = std::fs::read_dir("images")?;

    // for file in files {
    //     let start = Instant::now();
    //     let data = fs::read(file?.path()).await?;
    //     println!("Sending to {:?}", target_path);
    //     let mut s = UnixStream::connect(&target_path).await?;
    //     let len = (data.len() as u64).to_be_bytes();
    //     println!(
    //         "Started sending on {:?} ",
    //         SystemTime::now()
    //             .duration_since(UNIX_EPOCH)
    //             .unwrap()
    //             .as_millis()
    //     );

    //     s.write_all(&len).await?;
    //     println!(
    //         "Started actual sending on {:?} ",
    //         SystemTime::now()
    //             .duration_since(UNIX_EPOCH)
    //             .unwrap()
    //             .as_millis()
    //     );
    //     s.write_all(&data).await?;
    //     println!(
    //         "Started Sentt on {:?} ",
    //         SystemTime::now()
    //             .duration_since(UNIX_EPOCH)
    //             .unwrap()
    //             .as_millis()
    //     );

    //     println!("Sent in {}!", start.elapsed().as_nanos());
    // }
    let target_path = PathBuf::from("../uds_recv/rust_stream.sock");
    let file_path = PathBuf::from("images/img.jpg");

    // Total measurement
    let total_start = Instant::now();

    // Stage 1: read from disk
    let read_start = Instant::now();
    let data = fs::read(&file_path).await?;
    let read_done = Instant::now();

    println!("Sending to {:?}", target_path);
    let mut s = UnixStream::connect(&target_path).await?;
    let len = (data.len() as u64).to_be_bytes();

    // Stage 2: send header + payload
    let send_start_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let send_start = Instant::now();
    s.write_all(&len).await?;
    s.write_all(&data).await?;
    let send_done = Instant::now();

    let total_done = Instant::now();

    println!("Started sending on {} ms", send_start_ms);
    println!("Read time:   {} ms", (read_done - read_start).as_millis());
    println!("Send time:   {} ms", (send_done - send_start).as_millis());
    println!(
        "Total time:  {} µs (read + send, excludes connect)",
        (total_done - total_start).as_micros()
    );
    Ok(())
}
