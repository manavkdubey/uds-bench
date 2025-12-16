// recv.ts - Deno receiver
// Use the same socket path as Node receiver
const SOCK = "../uds_recv/rust_stream.sock";
const OUT_DIR = "./received_images";

async function readExact(conn: Deno.Conn, size: number): Promise<Uint8Array> {
  const buffer = new Uint8Array(size);
  let collected = 0;

  while (collected < size) {
    const n = await conn.read(buffer.subarray(collected));
    if (n === null) {
      throw new Error("Connection closed before reading all data");
    }
    collected += n;
  }

  return buffer;
}

async function handleConnection(conn: Deno.Conn) {
  const start = performance.now();
  try {
    // Read 8 byte length
    const lenBuf = await readExact(conn, 8);
    const dataView = new DataView(lenBuf.buffer);
    const len = Number(dataView.getBigUint64(0, false)); // big-endian

    // Read exact payload
    const payload = await readExact(conn, len);

    // Capture timestamp when payload is fully received (before disk write)
    // This measures socket transmission time, not including disk I/O
    const recvCompleteMs = Date.now();
    console.log("Received complete image from socket at", recvCompleteMs.toString(), "ms");

    // Mark a receive timestamp and use it for filename
    const startedReceivingNs = BigInt(Math.floor(performance.now() * 1_000_000));
    const fileName = `img_${startedReceivingNs}.jpg`;
    const outPath = `${OUT_DIR}/${fileName}`;

    await Deno.writeFile(outPath, payload);

    // Now that write is complete, log a precise nanosecond timestamp
    const recvCompleteNs = BigInt(Math.floor(performance.now() * 1_000_000));
    console.log("Image saved to disk at", recvCompleteNs.toString(), "ns");

    const elapsedNs = Number(recvCompleteNs - BigInt(Math.floor(start * 1_000_000)));
    console.log(`Received in ${elapsedNs} nanoseconds`);
    console.log("Saved to", outPath);
  } catch (err) {
    console.error("Error while receiving:", err);
  } finally {
    conn.close();
  }
}

async function main() {
  // Remove existing socket if present
  try {
    try {
      await Deno.remove(SOCK);
    } catch (removeErr) {
      // If remove fails, try to stat it first
      try {
        const stat = await Deno.stat(SOCK);
        if (stat.isFile || stat.isSocket) {
          // Force remove
          await Deno.remove(SOCK, { recursive: false });
        }
      } catch (statErr) {
        // File doesn't exist or can't be accessed, that's okay
      }
    }
    // Small delay to ensure the socket is fully removed
    await new Promise(resolve => setTimeout(resolve, 100));
  } catch (err) {
    // Ignore errors and continue - socket might not exist
  }

  // Ensure output directory exists
  try {
    await Deno.mkdir(OUT_DIR, { recursive: true });
  } catch (err) {
    console.error("Failed to create output dir:", err);
    Deno.exit(1);
  }

  try {
    const listener = Deno.listen({
      transport: "unix",
      path: SOCK,
    });

    console.log("Server listening on", SOCK);

    for await (const conn of listener) {
      handleConnection(conn);
    }
  } catch (err) {
    console.error("Error setting up listener:", err);
    Deno.exit(1);
  }
}

main().catch((err) => {
  console.error(err);
  Deno.exit(1);
});

