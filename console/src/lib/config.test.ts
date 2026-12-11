import { describe, expect, it } from 'vitest'
import { SCHEMA, report } from '../test/config-fixtures'
import { diffDocuments, effectiveByPath, envOverrides, getPath, parseInput, setPath, staleAgents, storableFields } from './config'

describe('storableFields', () => {
  it('flattens the storable roots through $ref and anyOf-null into typed leaves with their mode', () => {
    const fields = storableFields(SCHEMA.schema, SCHEMA.storable)
    expect(fields.map((f) => [f.path, f.section, f.mode, f.kind])).toEqual([
      ['limits.max_concurrency', 'limits', 'hot', 'integer'],
      ['limits.drain', 'limits', 'hot', 'boolean'],
      ['llm.temperature', 'llm', 'hot', 'number'],
      ['transport.kind', 'transport', 'restart', 'enum'],
      ['client_limits.overrides', 'client_limits', 'hot', 'json'],
    ])
    expect(fields[0]).toMatchObject({ min: 1, defaultValue: 4, description: 'Jobs at once' })
    expect(fields[2].max).toBe(2)
    expect(fields[3].options).toEqual(['rabbitmq', 'http', 'kafka'])
  })

  it('skips a storable path the schema does not have', () => {
    expect(storableFields(SCHEMA.schema, { 'nowhere.at_all': 'hot' })).toEqual([])
  })
})

describe('documents', () => {
  it('sets, reads and removes a nested value, pruning emptied parents', () => {
    const doc = setPath({}, 'limits.max_concurrency', 8)
    expect(getPath(doc, 'limits.max_concurrency')).toBe(8)
    expect(setPath(doc, 'limits.max_concurrency', undefined)).toEqual({})
  })

  it('diffs leaf by leaf', () => {
    const before = { limits: { max_concurrency: 4, drain: false } }
    const after = { limits: { max_concurrency: 8, drain: false }, transport: { kind: 'http' } }
    expect(diffDocuments(before, after)).toEqual([
      { path: 'limits.max_concurrency', before: 4, after: 8 },
      { path: 'transport.kind', before: undefined, after: 'http' },
    ])
  })

  it('parses typed input and refuses what the schema would refuse', () => {
    const [concurrency, drain, temperature, kind, overrides] = storableFields(SCHEMA.schema, SCHEMA.storable)
    expect(parseInput(concurrency, '')).toEqual({ value: undefined })
    expect(parseInput(concurrency, '0')).toEqual({ error: 'at least 1' })
    expect(parseInput(concurrency, '2.5')).toEqual({ error: 'must be a whole number' })
    expect(parseInput(drain, 'true')).toEqual({ value: true })
    expect(parseInput(temperature, '3')).toEqual({ error: 'at most 2' })
    expect(parseInput(kind, 'smtp')).toMatchObject({ error: expect.stringContaining('rabbitmq') })
    expect(parseInput(overrides, '{"fp": {}}')).toEqual({ value: { fp: {} } })
    expect(parseInput(overrides, '{')).toEqual({ error: 'not valid JSON' })
  })
})

describe('agents', () => {
  const reports = [report(), report({ agent_id: 'g1', role: 'gateway', config_versions: { global: 3 }, fields: [] })]

  it('names the agents of a scope that run an older version', () => {
    expect(staleAgents(reports, 'global', 3).map((r) => r.agent_id)).toEqual(['w1'])
    expect(staleAgents(reports, 'role:gateway', 1).map((r) => r.agent_id)).toEqual(['g1'])
  })

  it('finds the inherited value and the agents whose environment sets a field', () => {
    expect(effectiveByPath(reports, 'global').get('limits.max_concurrency')?.source).toBe('file')
    expect(envOverrides(reports, 'global', 'llm.temperature')).toEqual(['w1'])
    expect(envOverrides(reports, 'role:gateway', 'llm.temperature')).toEqual([])
  })
})
