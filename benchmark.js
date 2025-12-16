// benchmark.js - Measures total transmission time for all communication paths
const fs = require("fs").promises;
const fssync = require("fs");
const path = require("path");
const net = require("net");
const { spawn } = require("child_process");
const { exec } = require("child_process");
const { promisify } = require("util");
const execAsync = promisify(exec);

const TEST_IMAGE = path.join(__dirname, "uds-sender", "images", "img.jpg");

// Check if Deno is available
async function isDenoAvailable() {
  try {
    await execAsync("deno --version");
    return true;
  } catch (err) {
    return false;
  }
}
const NODE_RECV_SOCK = path.join(__dirname, "uds_recv", "rust_stream.sock");
const RUST_RECV_SOCK = path.join(__dirname, "uds_recv", "rust_stream.sock");
const RUST_SENDER_DIR = path.join(__dirname, "uds-sender");
const RUST_RECV_DIR = path.join(__dirname, "uds_recv");
const DENO_SENDER_DIR = path.join(__dirname, "deno-sender");
const DENO_RECV_DIR = path.join(__dirname, "deno-recv");

// Helper to write all data to socket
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

// Helper to read exact amount from socket
async function readExact(socket, size) {
  const chunks = [];
  let collected = 0;

  return new Promise((resolve, reject) => {
    function onData(chunk) {
      chunks.push(chunk);
      collected += chunk.length;
      if (collected >= size) {
        socket.pause();
        socket.removeListener("data", onData);
        socket.removeListener("error", onError);
        const buf = Buffer.concat(chunks, collected);
        const result = buf.slice(0, size);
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

// Test 1: Node -> Node
async function testNodeToNode() {
  console.log("\n=== Testing Node -> Node ===");
  
  return new Promise((resolve) => {
    // Start Node receiver
    const recvProcess = spawn("node", [path.join(__dirname, "uds_recv", "recv.js")], {
      cwd: path.join(__dirname, "uds_recv"),
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvStartTime = null;
    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      const match = output.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait a bit for receiver to start
    setTimeout(async () => {
      try {
        const imageData = await fs.readFile(TEST_IMAGE);
        
        const socket = net.createConnection({ path: NODE_RECV_SOCK }, async () => {
          const sendStartMs = Date.now();
          
          const lenBuf = Buffer.alloc(8);
          lenBuf.writeBigUInt64BE(BigInt(imageData.length), 0);
          
          await writeAll(socket, lenBuf);
          await writeAll(socket, imageData);
          
          const sendEndMs = Date.now();
          
          socket.end();
          
          // Wait for receiver to process
          setTimeout(() => {
            if (recvCompleteTime) {
              const totalTime = recvCompleteTime - sendStartMs;
              console.log(`Send start: ${sendStartMs} ms`);
              console.log(`Receive complete: ${recvCompleteTime} ms`);
              console.log(`Total time: ${totalTime} ms`);
              recvProcess.kill();
              resolve({ totalTime, sendStart: sendStartMs, recvComplete: recvCompleteTime });
            } else {
              console.log("Error: Could not capture receiver timestamp");
              recvProcess.kill();
              resolve(null);
            }
          }, 1000);
        });

        socket.on("error", (err) => {
          console.error("Socket error:", err);
          recvProcess.kill();
          resolve(null);
        });
      } catch (err) {
        console.error("Error:", err);
        recvProcess.kill();
        resolve(null);
      }
    }, 500);
  });
}

// Test 2: Node -> Rust
async function testNodeToRust() {
  console.log("\n=== Testing Node -> Rust ===");
  
  return new Promise((resolve) => {
    // Start Rust receiver
    const recvProcess = spawn("cargo", ["run", "--release"], {
      cwd: RUST_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      // Rust receiver prints: "Received complete image at {ms}" (Debug format may have quotes)
      const match = output.match(/Received complete image at ["']?(\d+)["']?/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(async () => {
      try {
        const imageData = await fs.readFile(TEST_IMAGE);
        
        const socket = net.createConnection({ path: RUST_RECV_SOCK }, async () => {
          const sendStartMs = Date.now();
          
          const lenBuf = Buffer.alloc(8);
          lenBuf.writeBigUInt64BE(BigInt(imageData.length), 0);
          
          await writeAll(socket, lenBuf);
          await writeAll(socket, imageData);
          
          socket.end();
          
          // Wait for receiver to process
          setTimeout(() => {
            if (recvCompleteTime) {
              const totalTime = recvCompleteTime - sendStartMs;
              console.log(`Send start: ${sendStartMs} ms`);
              console.log(`Receive complete: ${recvCompleteTime} ms`);
              console.log(`Total time: ${totalTime} ms`);
              recvProcess.kill();
              resolve({ totalTime, sendStart: sendStartMs, recvComplete: recvCompleteTime });
            } else {
              console.log("Error: Could not capture receiver timestamp");
              recvProcess.kill();
              resolve(null);
            }
          }, 1000);
        });

        socket.on("error", (err) => {
          console.error("Socket error:", err);
          recvProcess.kill();
          resolve(null);
        });
      } catch (err) {
        console.error("Error:", err);
        recvProcess.kill();
        resolve(null);
      }
    }, 2000); // Rust takes longer to start
  });
}

// Test 3: Rust -> Node
async function testRustToNode() {
  console.log("\n=== Testing Rust -> Node ===");
  
  return new Promise((resolve) => {
    // Start Node receiver
    const recvProcess = spawn("node", [path.join(__dirname, "uds_recv", "recv.js")], {
      cwd: path.join(__dirname, "uds_recv"),
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      const match = output.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(() => {
      // Start Rust sender
      const sendProcess = spawn("cargo", ["run", "--release"], {
        cwd: RUST_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      let sendStartTime = null;

      sendProcess.stdout.on("data", (data) => {
        const output = data.toString();
        // Rust sender prints: "Started sending on {ms} " (Debug format may have quotes)
        const match = output.match(/Started sending on ["']?(\d+)["']?/);
        if (match) {
          sendStartTime = parseInt(match[1]);
        }
      });

      // Wait for both processes
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 3000);
    }, 500);
  });
}

// Test 4: Rust -> Rust
async function testRustToRust() {
  console.log("\n=== Testing Rust -> Rust ===");
  
  return new Promise((resolve) => {
    // Start Rust receiver
    const recvProcess = spawn("cargo", ["run", "--release"], {
      cwd: RUST_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvCompleteTime = null;
    let recvOutput = "";

    recvProcess.stdout.on("data", (data) => {
      recvOutput += data.toString();
      // Rust receiver prints: "Received complete image at {ms}" (Debug format)
      // The Debug format for u128 just prints the number
      const match = recvOutput.match(/Received complete image at (\d+)/);
      if (match && !recvCompleteTime) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    recvProcess.stderr.on("data", (data) => {
      // Debug: log stderr to see compilation messages
      const output = data.toString();
      if (output.includes("Compiling") || output.includes("Finished")) {
        // Compilation in progress
      }
    });

    // Wait for receiver to start (longer for release mode compilation)
    setTimeout(() => {
      // Start Rust sender
      const sendProcess = spawn("cargo", ["run", "--release"], {
        cwd: RUST_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      let sendStartTime = null;
      let sendOutput = "";

      sendProcess.stdout.on("data", (data) => {
        sendOutput += data.toString();
        // Rust sender prints: "Started sending on {ms} " (Debug format)
        const match = sendOutput.match(/Started sending on (\d+)/);
        if (match && !sendStartTime) {
          sendStartTime = parseInt(match[1]);
        }
      });

      sendProcess.stderr.on("data", (data) => {
        // Debug: log stderr to see compilation messages
        const output = data.toString();
        if (output.includes("Compiling") || output.includes("Finished")) {
          // Compilation in progress
        }
      });

      // Wait longer for release mode (compilation + execution)
      // Rust sender sends all images, so we need to wait for at least one
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          if (sendOutput) console.log(`  Sender output sample: ${sendOutput.substring(0, 200)}`);
          if (recvOutput) console.log(`  Receiver output sample: ${recvOutput.substring(0, 200)}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 10000); // Longer timeout for release mode compilation
    }, 5000); // Longer wait for receiver to start (release mode compilation)
  });
}

// Test 5: Deno -> Node
async function testDenoToNode() {
  console.log("\n=== Testing Deno -> Node ===");
  
  return new Promise((resolve) => {
    // Start Node receiver
    const recvProcess = spawn("node", [path.join(__dirname, "uds_recv", "recv.js")], {
      cwd: path.join(__dirname, "uds_recv"),
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      const match = output.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(() => {
      // Start Deno sender
      const sendProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "send.ts"], {
        cwd: DENO_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      let sendStartTime = null;
      let sendOutput = "";

      // Handle spawn errors (e.g., Deno not found)
      sendProcess.on("error", (err) => {
        if (err.code === "ENOENT") {
          console.log("Deno not found - skipping Deno tests");
          recvProcess.kill();
          resolve(null);
        } else {
          console.error("Error spawning Deno:", err);
          recvProcess.kill();
          resolve(null);
        }
      });

      sendProcess.stdout.on("data", (data) => {
        sendOutput += data.toString();
        const match = sendOutput.match(/Started sending at (\d+) ms/);
        if (match) {
          sendStartTime = parseInt(match[1]);
        }
      });

      sendProcess.stderr.on("data", (data) => {
        // Deno might output compilation info to stderr
        const output = data.toString();
        if (output.includes("error") || output.includes("Error")) {
          console.error("Deno stderr:", output);
        }
      });

      // Wait for both processes
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          if (sendOutput) console.log(`  Deno sender output: ${sendOutput.substring(0, 300)}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 3000);
    }, 500);
  });
}

// Test 6: Node -> Deno
async function testNodeToDeno() {
  console.log("\n=== Testing Node -> Deno ===");
  
  return new Promise((resolve) => {
    // Start Deno receiver
    const recvProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "recv.ts"], {
      cwd: DENO_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    // Handle spawn errors (e.g., Deno not found)
    recvProcess.on("error", (err) => {
      if (err.code === "ENOENT") {
        console.log("Deno not found - skipping Deno tests");
        resolve(null);
      } else {
        console.error("Error spawning Deno:", err);
        resolve(null);
      }
    });

    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      const match = output.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(async () => {
      try {
        const imageData = await fs.readFile(TEST_IMAGE);
        
        const socket = net.createConnection({ path: NODE_RECV_SOCK }, async () => {
          const sendStartMs = Date.now();
          
          const lenBuf = Buffer.alloc(8);
          lenBuf.writeBigUInt64BE(BigInt(imageData.length), 0);
          
          await writeAll(socket, lenBuf);
          await writeAll(socket, imageData);
          
          socket.end();
          
          // Wait for receiver to process
          setTimeout(() => {
            if (recvCompleteTime) {
              const totalTime = recvCompleteTime - sendStartMs;
              console.log(`Send start: ${sendStartMs} ms`);
              console.log(`Receive complete: ${recvCompleteTime} ms`);
              console.log(`Total time: ${totalTime} ms`);
              recvProcess.kill();
              resolve({ totalTime, sendStart: sendStartMs, recvComplete: recvCompleteTime });
            } else {
              console.log("Error: Could not capture receiver timestamp");
              recvProcess.kill();
              resolve(null);
            }
          }, 1000);
        });

        socket.on("error", (err) => {
          console.error("Socket error:", err);
          recvProcess.kill();
          resolve(null);
        });
      } catch (err) {
        console.error("Error:", err);
        recvProcess.kill();
        resolve(null);
      }
    }, 500);
  });
}

// Test 7: Deno -> Rust
async function testDenoToRust() {
  console.log("\n=== Testing Deno -> Rust ===");
  
  return new Promise((resolve) => {
    // Start Rust receiver
    const recvProcess = spawn("cargo", ["run", "--release"], {
      cwd: RUST_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    let recvCompleteTime = null;
    let recvOutput = "";

    recvProcess.stdout.on("data", (data) => {
      recvOutput += data.toString();
      const match = recvOutput.match(/Received complete image at (\d+)/);
      if (match && !recvCompleteTime) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(() => {
      // Start Deno sender
      const sendProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "send.ts"], {
        cwd: DENO_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      // Handle spawn errors (e.g., Deno not found)
      sendProcess.on("error", (err) => {
        if (err.code === "ENOENT") {
          console.log("Deno not found - skipping Deno tests");
          recvProcess.kill();
          resolve(null);
        } else {
          console.error("Error spawning Deno:", err);
          recvProcess.kill();
          resolve(null);
        }
      });

      let sendStartTime = null;
      let sendOutput = "";

      sendProcess.stdout.on("data", (data) => {
        sendOutput += data.toString();
        const match = sendOutput.match(/Started sending at (\d+) ms/);
        if (match) {
          sendStartTime = parseInt(match[1]);
        }
      });

      sendProcess.stderr.on("data", (data) => {
        const output = data.toString();
        if (output.includes("error") || output.includes("Error")) {
          console.error("Deno stderr:", output);
        }
      });

      // Wait for both processes
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          if (sendOutput) console.log(`  Deno sender output: ${sendOutput.substring(0, 300)}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 5000);
    }, 2000); // Rust takes longer to start
  });
}

// Test 8: Rust -> Deno
async function testRustToDeno() {
  console.log("\n=== Testing Rust -> Deno ===");
  
  return new Promise((resolve) => {
    // Start Deno receiver
    const recvProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "recv.ts"], {
      cwd: DENO_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    // Handle spawn errors (e.g., Deno not found)
    recvProcess.on("error", (err) => {
      if (err.code === "ENOENT") {
        console.log("Deno not found - skipping Deno tests");
        resolve(null);
      } else {
        console.error("Error spawning Deno:", err);
        resolve(null);
      }
    });

    let recvCompleteTime = null;
    let recvOutput = "";

    recvProcess.stdout.on("data", (data) => {
      recvOutput += data.toString();
      const match = recvOutput.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    recvProcess.stderr.on("data", (data) => {
      // Deno might output compilation info to stderr
      const output = data.toString();
      if (output.includes("error") || output.includes("Error")) {
        console.error("Deno receiver stderr:", output);
      }
    });

    // Wait for receiver to start
    setTimeout(() => {
      // Start Rust sender
      const sendProcess = spawn("cargo", ["run", "--release"], {
        cwd: RUST_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      let sendStartTime = null;
      let sendOutput = "";

      sendProcess.stdout.on("data", (data) => {
        sendOutput += data.toString();
        const match = sendOutput.match(/Started sending on (\d+)/);
        if (match && !sendStartTime) {
          sendStartTime = parseInt(match[1]);
        }
      });

      // Wait for both processes
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          if (recvOutput) console.log(`  Deno receiver output: ${recvOutput.substring(0, 300)}`);
          if (sendOutput) console.log(`  Rust sender output: ${sendOutput.substring(0, 300)}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 10000); // Longer timeout for release mode compilation
    }, 3000); // Wait longer for Deno receiver to fully start and bind socket
  });
}

// Test 9: Deno -> Deno
async function testDenoToDeno() {
  console.log("\n=== Testing Deno -> Deno ===");
  
  return new Promise((resolve) => {
    // Start Deno receiver
    const recvProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "recv.ts"], {
      cwd: DENO_RECV_DIR,
      stdio: ["ignore", "pipe", "pipe"]
    });

    // Handle spawn errors (e.g., Deno not found)
    recvProcess.on("error", (err) => {
      if (err.code === "ENOENT") {
        console.log("Deno not found - skipping Deno tests");
        resolve(null);
      } else {
        console.error("Error spawning Deno:", err);
        resolve(null);
      }
    });

    let recvCompleteTime = null;

    recvProcess.stdout.on("data", (data) => {
      const output = data.toString();
      const match = output.match(/Received complete image from socket at (\d+) ms/);
      if (match) {
        recvCompleteTime = parseInt(match[1]);
      }
    });

    // Wait for receiver to start
    setTimeout(() => {
      // Start Deno sender
      const sendProcess = spawn("deno", ["run", "--allow-read", "--allow-write", "--allow-net", "send.ts"], {
        cwd: DENO_SENDER_DIR,
        stdio: ["ignore", "pipe", "pipe"]
      });

      // Handle spawn errors (e.g., Deno not found)
      sendProcess.on("error", (err) => {
        if (err.code === "ENOENT") {
          console.log("Deno not found - skipping Deno tests");
          recvProcess.kill();
          resolve(null);
        } else {
          console.error("Error spawning Deno:", err);
          recvProcess.kill();
          resolve(null);
        }
      });

      let sendStartTime = null;
      let sendOutput = "";

      sendProcess.stdout.on("data", (data) => {
        sendOutput += data.toString();
        const match = sendOutput.match(/Started sending at (\d+) ms/);
        if (match) {
          sendStartTime = parseInt(match[1]);
        }
      });

      sendProcess.stderr.on("data", (data) => {
        const output = data.toString();
        if (output.includes("error") || output.includes("Error")) {
          console.error("Deno stderr:", output);
        }
      });

      // Wait for both processes
      setTimeout(() => {
        if (sendStartTime && recvCompleteTime) {
          const totalTime = recvCompleteTime - sendStartTime;
          console.log(`Send start: ${sendStartTime} ms`);
          console.log(`Receive complete: ${recvCompleteTime} ms`);
          console.log(`Total time: ${totalTime} ms`);
          sendProcess.kill();
          recvProcess.kill();
          resolve({ totalTime, sendStart: sendStartTime, recvComplete: recvCompleteTime });
        } else {
          console.log("Error: Could not capture timestamps");
          console.log(`  Send start: ${sendStartTime}, Recv complete: ${recvCompleteTime}`);
          if (sendOutput) console.log(`  Deno sender output: ${sendOutput.substring(0, 300)}`);
          sendProcess.kill();
          recvProcess.kill();
          resolve(null);
        }
      }, 3000);
    }, 500);
  });
}

// Main function to run all tests
async function main() {
  console.log("Starting benchmark tests...");
  console.log(`Test image: ${TEST_IMAGE}`);

  // Check if test image exists
  try {
    await fs.access(TEST_IMAGE);
  } catch (err) {
    console.error(`Test image not found: ${TEST_IMAGE}`);
    process.exit(1);
  }

  const results = {
    rustToRust: null,
    nodeToNode: null,
    nodeToRust: null,
    rustToNode: null,
    denoToNode: null,
    nodeToDeno: null,
    denoToRust: null,
    rustToDeno: null,
    denoToDeno: null
  };

  // Run tests sequentially
  results.rustToRust = await testRustToRust();
  await new Promise(resolve => setTimeout(resolve, 1000)); // Wait between tests

  results.nodeToNode = await testNodeToNode();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.nodeToRust = await testNodeToRust();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.rustToNode = await testRustToNode();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.denoToNode = await testDenoToNode();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.nodeToDeno = await testNodeToDeno();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.denoToRust = await testDenoToRust();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.rustToDeno = await testRustToDeno();
  await new Promise(resolve => setTimeout(resolve, 1000));

  results.denoToDeno = await testDenoToDeno();

  // Print summary
  console.log("\n" + "=".repeat(50));
  console.log("BENCHMARK RESULTS");
  console.log("=".repeat(50));
  
  if (results.rustToRust) {
    console.log(`Rust -> Rust:   ${results.rustToRust.totalTime} ms`);
  } else {
    console.log(`Rust -> Rust:   FAILED`);
  }
  
  if (results.nodeToNode) {
    console.log(`Node -> Node:   ${results.nodeToNode.totalTime} ms`);
  } else {
    console.log(`Node -> Node:   FAILED`);
  }
  
  if (results.nodeToRust) {
    console.log(`Node -> Rust:   ${results.nodeToRust.totalTime} ms`);
  } else {
    console.log(`Node -> Rust:   FAILED`);
  }
  
  if (results.rustToNode) {
    console.log(`Rust -> Node:   ${results.rustToNode.totalTime} ms`);
  } else {
    console.log(`Rust -> Node:   FAILED`);
  }
  
  if (results.denoToNode) {
    console.log(`Deno -> Node:   ${results.denoToNode.totalTime} ms`);
  } else {
    console.log(`Deno -> Node:   FAILED`);
  }
  
  if (results.nodeToDeno) {
    console.log(`Node -> Deno:   ${results.nodeToDeno.totalTime} ms`);
  } else {
    console.log(`Node -> Deno:   FAILED`);
  }
  
  if (results.denoToRust) {
    console.log(`Deno -> Rust:   ${results.denoToRust.totalTime} ms`);
  } else {
    console.log(`Deno -> Rust:   FAILED`);
  }
  
  if (results.rustToDeno) {
    console.log(`Rust -> Deno:   ${results.rustToDeno.totalTime} ms`);
  } else {
    console.log(`Rust -> Deno:   FAILED`);
  }
  
  if (results.denoToDeno) {
    console.log(`Deno -> Deno:   ${results.denoToDeno.totalTime} ms`);
  } else {
    console.log(`Deno -> Deno:   FAILED`);
  }
  
  console.log("=".repeat(50));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});


