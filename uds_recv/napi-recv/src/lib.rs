use std::{
  fs,
  path::PathBuf,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use tokio::{fs as tokio_fs, io::AsyncReadExt, net::UnixListener};

use napi_derive::napi;

#[napi]
pub async fn start_recv(sock_path: String) -> napi::Result<()> {
  let sock = PathBuf::from(&sock_path);

  if sock.exists() {
    let _ = fs::remove_file(&sock);
  }

  let listener = UnixListener::bind(&sock)
    .map_err(|e| napi::Error::from_reason(format!("bind error: {}", e)))?;

  fs::create_dir_all("received_images").map_err(|e| napi::Error::from_reason(e.to_string()))?;

  loop {
    let (mut s, _) = listener
      .accept()
      .await
      .map_err(|e| napi::Error::from_reason(format!("accept error: {}", e)))?;

    let start = Instant::now();

    let mut len_buf = [0u8; 8];
    s.read_exact(&mut len_buf)
      .await
      .map_err(|e| napi::Error::from_reason(format!("read len error: {}", e)))?;

    let len = u64::from_be_bytes(len_buf) as usize;

    let mut buf = vec![0u8; len];
    s.read_exact(&mut buf).await.map_err(|e| {
      napi::Error::new(
        napi::Status::GenericFailure,
        format!("read body error: {}", e),
      )
    })?;

    // SAME timestamp code you had
    let now_ms = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_millis();

    println!("Received complete image at {}", now_ms);

    let path = PathBuf::from("received_images").join(format!("img_{}.jpg", now_ms));
    tokio_fs::write(&path, &buf)
      .await
      .map_err(|e| napi::Error::from_reason(format!("write error: {}", e)))?;

    println!("Received in {} nanoseconds", start.elapsed().as_nanos());
    println!("Saved to {:?}", path);
  }
}
