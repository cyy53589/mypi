import { appendFileSync, existsSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'
import { createFauxCore, fauxAssistantMessage as answer, fauxToolCall, getCurrentTools } from '@earendil-works/pi-ai'
import type { ExtensionAPI } from '@earendil-works/pi-coding-agent'

export default function fixture(pi: ExtensionAPI) {
  const scenario = process.env.FIXTURE_SCENARIO
  const trace = (event: string, data = {}) =>
    appendFileSync('trace.jsonl', JSON.stringify({ event, ...data }) + '\n')

  const core = createFauxCore({
    provider: 'ttswitch',
    api: 'mypi-fixture',
    models: [{ id: 'deepseek-v4.1-flash', reasoning: true }],
    tokensPerSecond: 2000
  })
  let calls = 0
  core.setResponses(Array.from({ length: 8 }, () => async ({ messages }, options) => {
    const call = ++calls
    const input = JSON.stringify(messages.at(-1)?.content)
    trace('model', {
      call,
      reasoning: options?.reasoning,
      tools: getCurrentTools(messages).length,
      syntheticContext: input.includes('SYNTHETIC_HOST_CONTEXT')
    })
    if (scenario === 'side' || scenario === 'revise') {
      if (call === 1) {
        while (!existsSync('release')) await sleep(10, undefined, { signal: options?.signal })
        return scenario === 'side'
          ? answer('原答 161')
          : answer(fauxToolCall('obsolete_action', {}), { stopReason: 'toolUse' })
      }
      return answer(scenario === 'side' ? 'ANSWER 29' : '修订答 77')
    }
    if (scenario === 'delegate' && input.includes('委托')) {
      return answer(
        [ { type: 'text', text: '我会准备委托。' },
          fauxToolCall('mypi_delegate', { title: '合成任务', spec: '委托合成算术', worktree: 'current' }) ],
        { stopReason: 'toolUse' }
      )
    }
    if (scenario === 'shell' && call === 1)
      return answer(fauxToolCall('bash', { command: 'sleep 2 && printf SYNTHETIC_SHELL_RESULT' }), {
        stopReason: 'toolUse'
      })
    if (scenario === 'shell') {
      trace('shell-result', { returned: input.includes('SYNTHETIC_SHELL_RESULT') })
      return answer('已读回合成命令结果')
    }
    return answer(input.includes('合成完成回执') ? '原会话已收到合成结果' : '独立回复 42')
  }))

  pi.registerProvider('ttswitch', {
    baseUrl: 'http://example.invalid',
    apiKey: 'unused',
    api: core.api,
    models: core.models,
    streamSimple: core.streamSimple
  })
  if (scenario === 'side') {
    pi.on('before_agent_start', async (_, ctx) => {
      await ctx.modelRegistry.refresh({ allowNetwork: false })
    })
  }
  pi.registerTool({
    name: 'obsolete_action',
    label: '过期动作计数',
    description: '合成夹具计数',
    parameters: { type: 'object', properties: {} },
    async execute() {
      trace('obsolete-action')
      return { content: [{ type: 'text', text: 'obsolete' }], details: {}, terminate: true }
    }
  })
}
