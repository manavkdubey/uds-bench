// send.ts - Deno sender
const TARGET_PATH = "../uds_recv/rust_stream.sock";

async function writeAll(conn: Deno.Conn, buffer: Uint8Array): Promise<void> {
  let written = 0;
  while (written < buffer.length) {
    const n = await conn.write(buffer.subarray(written));
    written += n;
  }
}

async function main() {
  // Use the same test image as the benchmark
  const filePath = "../uds-sender/images/img.jpg";
  let data: Uint8Array;
  try {
    data = await Deno.readFile(filePath);
  } catch (err) {
    console.error("Failed to read file", filePath, err);
    Deno.exit(1);
  }

  console.log("Sending to", TARGET_PATH);
  try {
    const conn = await Deno.connect({
      transport: "unix",
      path: TARGET_PATH,
    });

    // 8-byte BE length
    const lenBuf = new Uint8Array(8);
    const dataView = new DataView(lenBuf.buffer);
    dataView.setBigUint64(0, BigInt(data.length), false); // big-endian

    // Capture timestamp when starting to send (milliseconds since epoch)
    const sendStartMs = Date.now();
    console.log("Started sending at", sendStartMs.toString(), "ms");

    await writeAll(conn, lenBuf);
    await writeAll(conn, data);

    const sendEndMs = Date.now();

    console.log("Finished sending at", sendEndMs.toString(), "ms");
    console.log(
      "Sent whole image in ",
      (sendEndMs - sendStartMs).toString(),
      " ms",
    );

    conn.close();
  } catch (err) {
    console.error("Error while sending file", filePath, err);
    Deno.exit(1);
  }
}

main().catch((err) => {
  console.error(err);
  Deno.exit(1);
});

