import { spawnSync } from 'node:child_process'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
export const PYTHON = process.platform === 'win32' ? 'python' : 'python3'

function run(command, args) {
  const result = spawnSync(command, args, {
    cwd: ROOT,
    stdio: 'inherit',
    shell: process.platform === 'win32',
  })
  return result.status === 0
}

export function ensurePythonDriver() {
  const probe = spawnSync(PYTHON, ['-c', 'import psycopg2'], {
    cwd: ROOT,
    stdio: 'ignore',
    shell: process.platform === 'win32',
  })
  if (probe.status === 0) return

  if (process.platform === 'win32') {
    if (!run(PYTHON, ['-m', 'pip', 'install', '-r', 'requirements.txt'])) {
      throw new Error('Не удалось установить psycopg2-binary')
    }
    return
  }

  if (run('apt-get', ['install', '-y', 'python3-psycopg2'])) return
  if (run(PYTHON, ['-m', 'pip', 'install', '-r', 'requirements.txt'])) return
  throw new Error('Не удалось установить python3-psycopg2')
}
