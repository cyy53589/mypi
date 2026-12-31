import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { delimiter, dirname, join, resolve } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { test } from 'node:test'

const root = resolve(import.meta.dirname, '..')
const cli = join(root, 'node_modules', '@earendil-works', 'pi-coding-agent', 'dist', 'bundle', 'cli.js')
const marker = 'You are MyPi, a bot that runs in Orca.'
const fake = join(root, 'test', 'fake-orca.mjs')

function environment(t, scenario, receipt = 'ready') {
  const home = realpathSync(mkdtempSync(join(tmpdir(), 'mypi-fixture-')))
  const children = []
  t.after(async () => {
    await Promise.all(children.map((stop) => stop()))
    rmSync(home, { recursive: true, force: true })
  })
  const cwd = join(home, '.orca', 'bots', 'mypi')
  const agentDir = join(home, 'agent')
  mkdirSync(cwd, { recursive: true })
  mkdirSync(agentDir)
  const command = join(home, 'fake-orca')
  cpSync(fake, command)
  chmodSync(command, 0o700)

  const env = {
    HOME: home,
    TMPDIR: home,
    PATH: [dirname(process.execPath), '/usr/bin', '/bin'].join(delimiter),
    PI_CODING_AGENT_DIR: agentDir,
    ORCA_STRUCTURED_SESSION: '1',
    ORCA_AGENT_SESSION_ID: 'fixture-session',
    ORCA_BACKGROUND_LAUNCH: '1',
    ORCA_CLI_COMMAND: command,
    FIXTURE_SCENARIO: scenario,
    FIXTURE_RECEIPT: receipt
  }
  return {
    env, cwd, children,
    signal: (name) => writeFileSync(join(cwd, name), ''),
    trace() {
      const path = join(cwd, 'trace.jsonl')
      if (!existsSync(path)) return []
      return readFileSync(path, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse)
    }
  }
}

async function until(read, description) {
  for (const deadline = Date.now() + 8000; Date.now() < deadline;) {
    const value = read()
    if (value) return value
    await sleep(15)
  }
  assert.fail(description)
}

function contentText(content) {
  if (typeof content === 'string') return content
  return content?.filter((block) => block.type === 'text').map((block) => block.text).join('') ?? ''
}

function start(fixture, { identity = marker, session = [] } = {}) {
  const child = spawn(process.execPath, [
    cli, '--mode', 'rpc', '--offline', '--no-mcp', '--no-extensions', '--no-skills',
    '--no-context-files', '--no-approve', '--append-system-prompt', identity,
    '--extension', join(root, 'test', 'provider.ts'),
    '--extension', join(root, 'mypi-async.ts'),
    '--model', 'ttswitch/deepseek-v4.1-flash', '--thinking', 'off', ...session
  ], { cwd: fixture.cwd, env: fixture.env, stdio: ['pipe', 'pipe', 'pipe'] })
  const exited = once(child, 'close')
  const frames = []
  let stderr = ''
  let sequence = 0
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk })
  let buffered = ''
  child.stdout.setEncoding('utf8').on('data', (chunk) => {
    const rows = (buffered + chunk).split('\n')
    buffered = rows.pop()
    for (const line of rows) if (line.trim()) frames.push(JSON.parse(line))
  })
  async function stop() {
    if (child.exitCode !== null || child.signalCode !== null) return
    child.stdin.end()
    const kill = setTimeout(() => child.kill('SIGKILL'), 1500)
    try {
      await exited
    } finally {
      clearTimeout(kill)
    }
  }
  fixture.children.push(stop)
  async function rpc(type, fields = {}) {
    const id = 'rpc-' + ++sequence
    child.stdin.write(JSON.stringify({ id, type, ...fields }) + '\n')
    const response = await until(() => frames.find((frame) => frame.id === id), 'Missing RPC response: ' + type)
    assert.equal(response.success, true, response.error || stderr)
    return response.data
  }
  const texts = (role) => frames
    .filter((frame) => frame.type === 'message_end' && frame.message?.role === role)
    .map((frame) => contentText(frame.message.content))
    .filter(Boolean)
  return {
    rpc, frames, texts, stop,
    settled: (count = 1) => until(() => frames.filter((frame) => frame.type === 'agent_settled').length >= count,
      'Pi did not settle'),
    check() {
      assert.equal(frames.filter((frame) => frame.type === 'extension_error').length, 0, stderr)
    }
  }
}

test('host identity gates the extension and preserves default thinking elsewhere', async (t) => {
  const pi = start(environment(t, 'inactive'), { identity: 'Synthetic unrelated session' })
  const state = await pi.rpc('get_state')
  assert.equal(state.thinkingLevel, 'off')
  await pi.rpc('prompt', { message: '合成问候' })
  await pi.settled()
  assert.deepEqual(pi.texts('assistant'), ['独立回复 42'])
  pi.check()
})

for (const scenario of ['side', 'revise']) {
  test(scenario === 'side' ? 'side answer precedes the parked original' : 'steering discards the obsolete tool call',
    async (t) => {
      const fixture = environment(t, scenario)
      const pi = start(fixture)
      assert.equal((await pi.rpc('get_state')).thinkingLevel, 'high')
      await pi.rpc('prompt', { message: '[Orca: your live work now]\n<<<<\nSYNTHETIC_HOST_CONTEXT\n>>>>\n\n先求总和。' })
      await until(() => fixture.trace().some((row) => row.event === 'model'), 'First generation did not start')
      await pi.rpc('prompt', {
        message: scenario === 'side' ? '对了，13 加 16 是多少？' : '改成只求第一组合计。',
        streamingBehavior: 'steer'
      })
      if (scenario === 'side') {
        await until(() => pi.texts('assistant').includes('29'), 'Missing side answer before original release')
        assert.deepEqual(pi.texts('assistant'), ['29'])
      } else {
        await until(() => pi.texts('assistant').includes('修订答 77'), 'Missing revised answer before original release')
      }
      fixture.signal('release')
      await pi.settled()
      assert.deepEqual(pi.texts('assistant'), scenario === 'side' ? ['29', '原答 161'] : ['修订答 77'])
      const trace = fixture.trace()
      assert.equal(trace.filter((row) => row.event === 'obsolete-action').length, 0)
      const calls = trace.filter((row) => row.event === 'model')
      assert.deepEqual(calls.map((row) => row.reasoning), ['high', 'high'])
      if (scenario === 'side') {
        assert.ok(calls[0].syntheticContext)
        assert.equal(calls[1].syntheticContext, false)
        assert.equal(calls[1].tools, 0)
      }
      pi.check()
    })
}

test('dispatch releases foreground and accepts a receipt before synthetic host replay', async (t) => {
  const fixture = environment(t, 'delegate')
  const pi = start(fixture)
  const { sessionFile, sessionId } = await pi.rpc('get_state')
  assert.ok(sessionFile)
  await pi.rpc('prompt', { message: '委托合成算术' })
  await pi.settled()
  await pi.rpc('prompt', { message: '合成插问' })
  await pi.settled(2)
  assert.equal(pi.texts('assistant').at(-1), '独立回复 42')
  assert.ok(!pi.texts('custom').some((message) => message.includes('已接单')))
  fixture.signal('receipt')
  await until(() => pi.texts('custom').some((message) => message.includes('Worker 已接单')), 'Missing confirmed dispatch')
  const dispatch = fixture.trace().filter((row) => row.event === 'dispatch')
  assert.equal(dispatch.length, 1)
  assert.deepEqual(dispatch[0].args.slice(0, 12), [
    'orchestration', 'worker-start', '--environment', 'local', '--worktree', 'current',
    '--agent', 'codex', '--model', 'gpt-6.2-sol', '--effort', 'high'
  ])
  assert.match(dispatch[0].spec, /worker_done/u)
  pi.check()
  await pi.stop()

  assert.ok(existsSync(sessionFile))
  const reopened = start(fixture, { session: ['--session', sessionFile] })
  assert.equal((await reopened.rpc('get_state')).sessionId, sessionId)
  const history = await reopened.rpc('get_messages')
  assert.ok(history.messages.some((m) => m.role === 'user' && contentText(m.content) === '委托合成算术'))
  await reopened.rpc('prompt', { message: '合成完成回执' })
  await reopened.settled()
  assert.equal(reopened.texts('assistant').at(-1), '原会话已收到合成结果')
  assert.equal(fixture.trace().filter((row) => row.event === 'dispatch').length, 1)
  reopened.check()
})

test('unknown receipt prevents duplicate dispatch in the same process', async (t) => {
  const fixture = environment(t, 'delegate', 'unknown')
  const pi = start(fixture)
  await pi.rpc('prompt', { message: '委托合成算术' })
  await pi.settled()
  fixture.signal('receipt')
  await until(() => pi.texts('custom').some((message) => message.includes('接单回执未确认')), 'Missing unknown receipt')
  await pi.rpc('prompt', { message: '再次委托合成算术' })
  await pi.settled(2)
  assert.equal(fixture.trace().filter((row) => row.event === 'dispatch').length, 1)
  assert.ok(pi.texts('custom').some((message) => message.includes('本次未重派')))
  pi.check()
})

test('slow local command returns to its own Pi session', async (t) => {
  const fixture = environment(t, 'shell')
  const pi = start(fixture)
  await pi.rpc('prompt', { message: '运行合成慢命令' })
  await pi.settled()
  assert.ok(pi.texts('custom').some((message) => message.includes('还在后台运行')))
  await pi.settled(2)
  assert.deepEqual(fixture.trace().filter((row) => row.event === 'shell-result'), [
    { event: 'shell-result', returned: true }
  ])
  assert.deepEqual(pi.texts('assistant'), ['已读回合成命令结果'])
  pi.check()
})
