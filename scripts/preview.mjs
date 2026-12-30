import { spawn } from 'node:child_process'
import { ensurePythonDriver, PYTHON, ROOT } from './python_env.mjs'

ensurePythonDriver()
const child = spawn(PYTHON, ['dashboard_server.py', ...process.argv.slice(2)], {
  cwd: ROOT,
  stdio: 'inherit',
  env: process.env,
})

child.on('exit', (code, signal) => {
  if (signal) {
    process.kill(process.pid, signal)
    return
  }
  process.exit(code ?? 1)
})
