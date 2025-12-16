// recv.js
const fs = require("fs").promises;
const fssync = require("fs");
const path = require("path");
const net = require("net");

const SOCK = path.join(__dirname, "rust_stream.sock"); // same as Rust receiver
const OUT_DIR = path.join(__dirname, "received_images");

async function readExact(socket, size) {
  // Collect chunks until size bytes reached
  const chunks = [];
  let collected = 0;

  return new Promise((resolve, reject) => {
    function onData(chunk) {
      chunks.push(chunk);
      collected += chunk.length;
      if (collected >= size) {
        socket.pause(); // stop further 'data' until we slice
        socket.removeListener("data", onData);
        socket.removeListener("error", onError);
        const buf = Buffer.concat(chunks, collected);
        const result = buf.slice(0, size);
        // Put leftover back into stream: push remaining bytes back to the socket's readable buffer
        const leftover = buf.slice(size);
        if (leftover.length > 0) {
          if (typeof socket.unshift === "function") socket.unshift(leftover);
        }
        resolve(result);
      }
    }

    function onError(err) {
      socket.removeListener("data", onData);
      reject(err);
    }

    socket.on("data", onData);
    socket.on("error", onError);
    socket.resume();
  });
}

async function handleConnection(socket) {
  const start = process.hrtime.bigint();
  try {
    // Read 8 byte length
    const lenBuf = await readExact(socket, 8);
    const len = Number(lenBuf.readBigUInt64BE(0));
    // Read exact payload
    const payload = await readExact(socket, len);

    // Capture timestamp when payload is fully received (before disk write)
    // This measures socket transmission time, not including disk I/O
    const recvCompleteMs = Date.now();
    console.log("Received complete image from socket at", recvCompleteMs.toString(), "ms");

    // Mark a receive timestamp (ns) and use it for filename
    const startedReceivingNs = process.hrtime.bigint();
    const fileName = `img_${startedReceivingNs}.jpg`;
    const outPath = path.join(OUT_DIR, fileName);

    await fs.writeFile(outPath, payload);

    // Now that write is complete, log a precise nanosecond timestamp
    const recvCompleteNs = process.hrtime.bigint();
    console.log("Image saved to disk at", recvCompleteNs.toString(), "ns");

    const elapsedNs = Number(recvCompleteNs - start);
    console.log(`Received in ${elapsedNs} nanoseconds`);
    console.log("Saved to", outPath);
  } catch (err) {
    console.error("Error while receiving:", err);
  } finally {
    socket.end();
  }
}

async function main() {
  // Remove existing socket if present
  try {
    if (fssync.existsSync(SOCK)) {
      fssync.unlinkSync(SOCK);
    }
  } catch (err) {
    console.warn("Could not remove existing socket file, continuing:", err);
  }

  // Ensure output directory exists
  try {
    await fs.mkdir(OUT_DIR, { recursive: true });
  } catch (err) {
    console.error("Failed to create output dir:", err);
    process.exit(1);
  }

  const server = net.createServer((socket) => {
    // Pause automatic flowing mode until we call resume in readExact
    socket.pause();
    handleConnection(socket);
  });

  server.on("error", (err) => {
    console.error("Server error:", err);
  });

  server.listen(SOCK, () => {
    console.log("Server listening on", SOCK);
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
