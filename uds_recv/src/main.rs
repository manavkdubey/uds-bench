use std::{
    fs,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{fs as tokio_fs, io::AsyncReadExt, net::UnixListener};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let sock = PathBuf::from("rust_stream.sock");
    if sock.exists() {
        let _ = fs::remove_file(&sock);
    }
    let listener = UnixListener::bind(&sock)?;
    fs::create_dir_all("received_images")?;
    loop {
        let (mut s, _) = listener.accept().await?;
        let total_start = Instant::now();
        let mut len_buf = [0u8; 8];
        s.read_exact(&mut len_buf).await?;
        let len = u64::from_be_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        let recv_start = Instant::now();
        s.read_exact(&mut buf).await?;
        let recv_done = Instant::now();
        println!(
            "Received complete image at {:?}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let path = PathBuf::from("received_images").join(format!("img_{}.jpg", now_ms));
        let write_start = Instant::now();
        tokio_fs::write(&path, &buf).await?;
        let write_done = Instant::now();

        println!("Receive (socket read) time: {} µs", (recv_done - recv_start).as_micros());
        println!("Write time:                {} µs", (write_done - write_start).as_micros());
        println!(
            "Total time (recv+write):   {} µs",
            (write_done - total_start).as_micros()
        );
        println!("Saved to {:?}", path);
    }
}
