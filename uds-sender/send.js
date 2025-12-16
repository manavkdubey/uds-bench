// send.js
const fs = require("fs").promises;
const path = require("path");
const net = require("net");
const { performance } = require("perf_hooks");

const TARGET_PATH = path.join("..", "uds_recv", "rust_stream.sock"); // same as Rust sender

async function writeAll(socket, buffer) {
  return new Promise((resolve, reject) => {
    const ok = socket.write(buffer, (err) => {
      if (err) reject(err);
      else resolve();
    });
    if (!ok) {
      socket.once("drain", () => resolve());
    }
  });
}

async function main() {
  const imagesDir = path.join(__dirname, "images");
  let entries;
  try {
    entries = await fs.readdir(imagesDir, { withFileTypes: true });
  } catch (err) {
    console.error("Failed to read images directory:", err);
    process.exit(1);
  }

  for (const ent of entries) {
    if (!ent.isFile()) continue;

    const filePath = path.join(imagesDir, ent.name);
    const start = process.hrtime.bigint();
    let data;
    try {
      data = await fs.readFile(filePath);
    } catch (err) {
      console.error("Failed to read file", filePath, err);
      continue;
    }

    console.log("Sending to", TARGET_PATH);
    await new Promise((resolve, reject) => {
      const socket = net.createConnection({ path: TARGET_PATH }, async () => {
        try {
          // 8-byte BE length
          const lenBuf = Buffer.alloc(8);
          // Use BigInt for safety with large files
          lenBuf.writeBigUInt64BE(BigInt(data.length), 0);
          // Capture timestamp when starting to send (milliseconds since epoch)
          const sendStartMs = Date.now();
          console.log("Started sending at", sendStartMs.toString(), "ms");

          await writeAll(socket, lenBuf);
          await writeAll(socket, data);

          const sendEndMs = Date.now();

          console.log("Finished sending at", sendEndMs.toString(), "ms");
          console.log(
            "Sent whole image in ",
            (sendEndMs - sendStartMs).toString(),
            " ms",
          );
          const elapsedNs = Number(process.hrtime.bigint() - start);
          console.log(`Sent in ${elapsedNs} nanoseconds`);
          socket.end();
          resolve();
        } catch (err) {
          socket.destroy();
          reject(err);
        }
      });

      socket.on("error", (err) => {
        reject(err);
      });
    }).catch((err) => {
      console.error("Error while sending file", filePath, err);
    });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
