import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import type { TestProject } from 'vitest/node'

declare module 'vitest' {
  export interface ProvidedContext {
    serverBinary: string
  }
}

// Builds the Go test server one time for the whole run. Each test starts its own process of it.
export default function setup(project: TestProject) {
  const directory = mkdtempSync(join(tmpdir(), 'push-e2e-'))
  const binary = join(directory, 'server')
  execFileSync('go', ['build', '-o', binary, './browser/e2e/server'], {
    cwd: resolve(import.meta.dirname, '../..'),
    stdio: 'inherit',
  })
  project.provide('serverBinary', binary)

  return () => rmSync(directory, { recursive: true, force: true })
}
