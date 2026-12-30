import { spawnSync } from 'node:child_process'
import { ensurePythonDriver, PYTHON, ROOT } from './python_env.mjs'

ensurePythonDriver()
const result = spawnSync(PYTHON, ['migrate_db.py'], {
  cwd: ROOT,
  stdio: 'inherit',
  env: process.env,
})
process.exit(result.status ?? 1)
