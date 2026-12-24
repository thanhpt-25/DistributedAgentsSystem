// Pure helpers for the Configuration page (Console v2 Phase D4, das-config-store Req 10.1): the storable fields as a
// flat list generated from the Agent_Config JSON Schema, reading and writing a nested document by dotted path, the
// diff shown before saving, and which agents still run an older version.
import type { AgentConfigReport, ConfigDocument, ConfigScope, EffectiveField, FieldMode, JsonSchema } from '../api/types'

export const SCOPES: ConfigScope[] = ['global', 'role:gateway', 'role:manager', 'role:worker']

export type FieldKind = 'number' | 'integer' | 'boolean' | 'enum' | 'string' | 'json'

export interface FieldSpec {
  path: string
  /** The storable root this field belongs to (its section), e.g. `limits` or `client_limits`. */
  section: string
  mode: FieldMode
  kind: FieldKind
  options?: string[]
  min?: number
  max?: number
  defaultValue?: unknown
  description?: string
}

const MAX_DEPTH = 6

/** The node a `$ref` names (`#/$defs/Name`), or the node itself. */
function deref(node: JsonSchema, root: JsonSchema): JsonSchema {
  let current = node
  for (let i = 0; i < 10 && current.$ref; i++) {
    const name = current.$ref.split('/').at(-1) ?? ''
    current = { ...(root.$defs?.[name] ?? {}), ...withoutRef(current) }
  }
  return current
}

function withoutRef(node: JsonSchema): JsonSchema {
  const copy = { ...node }
  delete copy.$ref
  return copy
}

/** The non-null branch of an `anyOf [X, null]` (a field that may be left unset), dereferenced. */
function unwrap(node: JsonSchema, root: JsonSchema): JsonSchema {
  const resolved = deref(node, root)
  if (!resolved.anyOf) return resolved
  const branches = resolved.anyOf.filter((b) => b.type !== 'null')
  if (branches.length !== 1) return resolved
  const branch = deref(branches[0], root)
  return { ...branch, default: resolved.default ?? branch.default, description: resolved.description ?? branch.description }
}

/** The schema node at a dotted path, or undefined when the path leaves the schema. */
function nodeAt(root: JsonSchema, path: string): JsonSchema | undefined {
  let node: JsonSchema | undefined = root
  for (const part of path.split('.')) {
    node = node && unwrap(node, root).properties?.[part]
    if (!node) return undefined
  }
  return node && unwrap(node, root)
}

function kindOf(node: JsonSchema): Pick<FieldSpec, 'kind' | 'options'> {
  if (node.enum && node.enum.every((v) => typeof v === 'string')) return { kind: 'enum', options: node.enum as string[] }
  if (node.const !== undefined && typeof node.const === 'string') return { kind: 'enum', options: [node.const] }
  switch (node.type) {
    case 'number':
      return { kind: 'number' }
    case 'integer':
      return { kind: 'integer' }
    case 'boolean':
      return { kind: 'boolean' }
    case 'string':
      return { kind: 'string' }
    default:
      return { kind: 'json' } // a list, a mapping or a union: edited as JSON
  }
}

function expand(root: JsonSchema, node: JsonSchema, path: string, section: string, mode: FieldMode, depth: number, out: FieldSpec[]) {
  const resolved = unwrap(node, root)
  if (resolved.properties && depth < MAX_DEPTH) {
    for (const [name, child] of Object.entries(resolved.properties)) expand(root, child, `${path}.${name}`, section, mode, depth + 1, out)
    return
  }
  out.push({
    path,
    section,
    mode,
    ...kindOf(resolved),
    min: resolved.minimum ?? resolved.exclusiveMinimum,
    max: resolved.maximum ?? resolved.exclusiveMaximum,
    defaultValue: resolved.default,
    description: resolved.description,
  })
}

/** Every storable leaf field, in the order of the storable list, each with its Field_Mode and an input kind. */
export function storableFields(schema: JsonSchema, storable: Record<string, FieldMode>): FieldSpec[] {
  const out: FieldSpec[] = []
  for (const [path, mode] of Object.entries(storable)) {
    const node = nodeAt(schema, path)
    if (!node) continue
    expand(schema, node, path, path.split('.')[0], mode, 0, out)
  }
  return out
}

// ---- documents

export const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

export function getPath(doc: unknown, path: string): unknown {
  let current: unknown = doc
  for (const part of path.split('.')) {
    if (!isObject(current)) return undefined
    current = current[part]
  }
  return current
}

/** A copy of `doc` with `value` at `path`; `undefined` removes the field and any parent it leaves empty. */
export function setPath(doc: ConfigDocument, path: string, value: unknown): ConfigDocument {
  const [head, ...rest] = path.split('.')
  const copy: ConfigDocument = { ...doc }
  if (rest.length === 0) {
    if (value === undefined) delete copy[head]
    else copy[head] = value
    return copy
  }
  const child = setPath(isObject(copy[head]) ? (copy[head] as ConfigDocument) : {}, rest.join('.'), value)
  if (Object.keys(child).length === 0) delete copy[head]
  else copy[head] = child
  return copy
}

/** The leaves of a document by dotted path (a list or a scalar is a leaf). */
export function leaves(doc: unknown, prefix = ''): Map<string, unknown> {
  const out = new Map<string, unknown>()
  if (!isObject(doc)) return out
  for (const [key, value] of Object.entries(doc)) {
    const path = prefix ? `${prefix}.${key}` : key
    if (isObject(value) && Object.keys(value).length > 0) for (const [p, v] of leaves(value, path)) out.set(p, v)
    else out.set(path, value)
  }
  return out
}

export interface Change {
  path: string
  before: unknown
  after: unknown
}

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b)

/** What saving `after` over `before` changes, path by path, sorted. */
export function diffDocuments(before: ConfigDocument, after: ConfigDocument): Change[] {
  const a = leaves(before)
  const b = leaves(after)
  const paths = [...new Set([...a.keys(), ...b.keys()])].sort()
  return paths.filter((p) => !same(a.get(p), b.get(p))).map((path) => ({ path, before: a.get(path), after: b.get(path) }))
}

export const show = (value: unknown): string => (value === undefined ? '(unset)' : JSON.stringify(value))

/** The text an input shows for a stored value ('' when unset). */
export function toText(spec: FieldSpec, value: unknown): string {
  if (value === undefined || value === null) return ''
  if (spec.kind === 'json') return JSON.stringify(value, null, 2)
  return String(value)
}

/** The value typed into a field: `undefined` for empty (unset, inherit), or an error to show under the input. */
export function parseInput(spec: FieldSpec, text: string): { value: unknown } | { error: string } {
  const raw = text.trim()
  if (raw === '') return { value: undefined }
  switch (spec.kind) {
    case 'number':
    case 'integer': {
      const n = Number(raw)
      if (!Number.isFinite(n)) return { error: 'not a number' }
      if (spec.kind === 'integer' && !Number.isInteger(n)) return { error: 'must be a whole number' }
      if (spec.min !== undefined && n < spec.min) return { error: `at least ${spec.min}` }
      if (spec.max !== undefined && n > spec.max) return { error: `at most ${spec.max}` }
      return { value: n }
    }
    case 'boolean':
      return raw === 'true' ? { value: true } : raw === 'false' ? { value: false } : { error: 'true or false' }
    case 'enum':
      return spec.options?.includes(raw) ? { value: raw } : { error: `one of ${spec.options?.join(', ')}` }
    case 'string':
      return { value: text }
    case 'json':
      try {
        return { value: JSON.parse(raw) }
      } catch {
        return { error: 'not valid JSON' }
      }
  }
}

// ---- agents

/** The agents a scope reaches: every agent for `global`, the role's agents for `role:{role}`. */
export function reached(reports: AgentConfigReport[], scope: ConfigScope): AgentConfigReport[] {
  return scope === 'global' ? reports : reports.filter((r) => `role:${r.role}` === scope)
}

/** The version of `scope` an agent runs (0: none). */
export const runningVersion = (report: AgentConfigReport, scope: ConfigScope): number => report.config_versions[scope] ?? 0

/** The agents of `scope` that still run a version older than `active`. */
export const staleAgents = (reports: AgentConfigReport[], scope: ConfigScope, active: number): AgentConfigReport[] =>
  reached(reports, scope).filter((r) => runningVersion(r, scope) < active)

/** For each path, the effective field of the first reached agent that reports it (what a field would inherit). */
export function effectiveByPath(reports: AgentConfigReport[], scope: ConfigScope): Map<string, EffectiveField> {
  const out = new Map<string, EffectiveField>()
  for (const report of reached(reports, scope)) for (const f of report.fields) if (!out.has(f.path)) out.set(f.path, f)
  return out
}

/** The agents of `scope` whose environment sets `path` (or a section above it): a stored value would not apply there. */
export function envOverrides(reports: AgentConfigReport[], scope: ConfigScope, path: string): string[] {
  return reached(reports, scope)
    .filter((r) => r.fields.some((f) => f.source === 'env' && (f.path === path || path.startsWith(`${f.path}.`) || f.path.startsWith(`${path}.`))))
    .map((r) => r.agent_id)
}
