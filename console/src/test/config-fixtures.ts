// Shared fixtures for the Configuration page tests (Console v2 Phase D4): a small Agent_Config schema in the shape
// pydantic emits ($defs, anyOf with null), and agent reports.
import type { AgentConfigReport, ConfigSchema } from '../api/types'

export const SCHEMA: ConfigSchema = {
  scopes: ['global', 'role:gateway', 'role:manager', 'role:worker'],
  keep: 100,
  storable: { 'limits': 'hot', 'llm.temperature': 'hot', 'transport.kind': 'restart', 'client_limits.overrides': 'hot' },
  schema: {
    type: 'object',
    $defs: {
      Limits: {
        type: 'object',
        properties: {
          max_concurrency: { type: 'integer', minimum: 1, default: 4, description: 'Jobs at once' },
          drain: { type: 'boolean', default: false },
        },
      },
    },
    properties: {
      limits: { $ref: '#/$defs/Limits' },
      llm: { type: 'object', properties: { temperature: { anyOf: [{ type: 'number', maximum: 2 }, { type: 'null' }], default: null } } },
      transport: { type: 'object', properties: { kind: { enum: ['rabbitmq', 'http', 'kafka'], default: 'rabbitmq' } } },
      client_limits: { type: 'object', properties: { overrides: { type: 'object', additionalProperties: { type: 'object' } } } },
    },
  },
}

export const report = (over: Partial<AgentConfigReport> = {}): AgentConfigReport => ({
  agent_id: 'w1',
  role: 'worker',
  config_versions: { global: 2 },
  pending_restart: [],
  fields: [
    { path: 'limits.max_concurrency', value: 4, source: 'file', mode: 'hot' },
    { path: 'llm.temperature', value: 0.7, source: 'env', mode: 'hot' },
  ],
  seen_seconds_ago: 3,
  ...over,
})
