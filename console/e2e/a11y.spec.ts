// WCAG 2.2 AA checks with axe (das-quality Req 8.2): every Main_Page and the Compare view, in the light and the dark
// colour mode, against the production build and the mock Gateway. A serious or critical violation fails the run.
import AxeBuilder from '@axe-core/playwright'
import { expect, test, type Locator, type Page } from '@playwright/test'

const OPERATOR = 'e2e-operator-key'
const TAGS = ['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa']

// Each page, with what shows it has loaded.
const PAGES: [string, (page: Page) => Locator][] = [
  ['/#/', (p) => p.getByRole('heading', { name: 'Overview', exact: true, level: 1 })],
  ['/#/requests', (p) => p.getByRole('heading', { name: 'Requests', exact: true, level: 1 })],
  ['/#/requests/r-done?tab=summary', (p) => p.getByRole('heading', { name: 'Final result', exact: true })],
  ['/#/requests/r-done?tab=flow', (p) => p.getByRole('group', { name: 'Plan graph' })],
  ['/#/requests/r-done?tab=timeline', (p) => p.getByRole('group', { name: 'Timeline by agent' })],
  ['/#/requests/r-done?tab=messages', (p) => p.getByRole('list', { name: 'Messages between agents' })],
  ['/#/agents', (p) => p.getByRole('heading', { name: 'Agents', exact: true, level: 1 })],
  ['/#/live', (p) => p.getByRole('heading', { name: 'Live feed', exact: true, level: 1 })],
  ['/#/dlq', (p) => p.getByRole('heading', { name: 'Dead letters', exact: true, level: 1 })],
  ['/#/usage', (p) => p.getByRole('heading', { name: 'Usage & cost', exact: true, level: 1 })],
  ['/#/quality', (p) => p.getByRole('heading', { name: 'Runs', exact: true })],
  ['/#/quality?tab=reviewer', (p) => p.getByText(/Reviewer stats need Prometheus/)],
  ['/#/compare?a=r-done&b=r-run', (p) => p.getByRole('table', { name: 'Totals of both Requests' })],
]

test.beforeEach(async ({ request }) => {
  await request.post('/__reset')
})

async function signIn(page: Page, mode: 'light' | 'dark') {
  await page.goto('/')
  await page.getByLabel('API key').fill(OPERATOR)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.getByLabel('Colour mode').click()
  await page.getByRole('button', { name: mode === 'dark' ? 'Dark' : 'Light' }).click()
  await expect(page.locator('html')).toHaveAttribute('data-coreui-theme', mode)
}

for (const mode of ['light', 'dark'] as const) {
  test(`has no serious or critical accessibility violation, ${mode} mode`, async ({ page }) => {
    test.setTimeout(120_000)
    await signIn(page, mode)
    const found: string[] = []
    for (const [url, ready] of PAGES) {
      await page.goto(url)
      await expect(ready(page)).toBeVisible()
      const { violations } = await new AxeBuilder({ page }).withTags(TAGS).analyze()
      for (const v of violations.filter((x) => x.impact === 'serious' || x.impact === 'critical')) {
        found.push(`${url} [${v.impact}] ${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(' ')).join(' | ')}`)
      }
    }
    expect(found, found.join('\n')).toEqual([])
  })
}
