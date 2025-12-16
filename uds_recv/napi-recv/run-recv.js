const { startRecv } = require('./index.js')
const path = require('path')

// Use the same socket path as the Rust code expects (relative to project root)
const SOCK_PATH = path.join(__dirname, '..', 'rust_stream.sock')

console.log('Starting Rust receiver...')
console.log(`Socket path: ${SOCK_PATH}`)
console.log('Press Ctrl+C to stop')
console.log('')

startRecv(SOCK_PATH)
  .then(() => {
    // This will never be reached since startRecv runs in an infinite loop
    console.log('Receiver started successfully')
  })
  .catch((err) => {
    console.error('Error starting receiver:', err)
    process.exit(1)
  })

