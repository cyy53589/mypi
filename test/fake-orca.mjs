#!/usr/bin/env node
import { appendFileSync, existsSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'

let spec = ''
for await (const chunk of process.stdin) spec += chunk
appendFileSync('trace.jsonl', JSON.stringify({ event: 'dispatch', args: process.argv.slice(2), spec }) + '\n')
while (!existsSync('receipt')) await sleep(10)
console.log(
  process.env.FIXTURE_RECEIPT === 'unknown'
    ? '{}'
    : JSON.stringify({ ok: true, result: { state: 'ready', dispatchId: 'ctx_synthetic', taskId: 'task_synthetic' } })
)
