// Request detail with 50 Jobs draws its Flow graph within 1 s of navigation (das-quality Req 9.2), the median of three
// loads of the production build against the mock gateway.
import { expect, test } from '@playwright/test'

const LOADS = 3
const BUDGET_MS = 1000
const JOBS = 50

test('draws the Flow graph of a 50-Job Request within a second', async ({ page }) => {
  await page.goto('/')
  await page.getByLabel('API key').fill('e2e-operator-key')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.goto('/#/requests/r-big?tab=flow')
  const times: number[] = []
  for (let i = 0; i < LOADS; i++) {
    await page.reload()
    // performance.now() counts from the start of this navigation; the first frame with every Job drawn ends the clock.
    const drawn = await page.waitForFunction(
      (jobs) => document.querySelectorAll('.flow-node:not(.flow-final):not(.replaced)').length >= jobs && performance.now(),
      JOBS,
      { polling: 'raf', timeout: 10_000 },
    )
    times.push(Number(await drawn.jsonValue()))
  }
  const median = [...times].sort((a, b) => a - b)[Math.floor(LOADS / 2)]
  console.log(`Flow of ${JOBS} Jobs drawn after ${times.map((t) => Math.round(t)).join(', ')} ms (median ${Math.round(median)})`)
  expect(median).toBeLessThan(BUDGET_MS)
})
