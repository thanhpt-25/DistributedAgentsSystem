// The critical flows, in a real browser, against the production build and the mock Gateway (e2e/mock-gateway.mjs).
import { expect, test, type Page } from '@playwright/test'

const OPERATOR = 'e2e-operator-key'
const READER = 'e2e-reader-key'

test.beforeEach(async ({ request }) => {
  await request.post('/__reset') // the mock keeps state that drain, replay, cancel and submit change
})

async function signIn(page: Page, key: string) {
  await page.goto('/')
  await page.getByLabel('API key').fill(key)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
}

test('refuses a wrong key', async ({ page }) => {
  await page.goto('/')
  await page.getByLabel('API key').fill('nope')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('alert')).toHaveText('That key was not accepted.')
})

test('shows an Operator the fleet, the queue and every page', async ({ page }) => {
  await signIn(page, OPERATOR)
  await expect(page.getByText('3/4')).toBeVisible() // agents available
  await expect(page.getByRole('link', { name: 'Dead letters' })).toBeVisible()
  await expect(page.getByLabel('Tenant scope')).toBeVisible()
})

test('shows a request with its result, and follows it live until it finishes', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-done')
  await expect(page.getByText('Answer from the stub.')).toBeVisible()
  await expect(page.getByText('Worker answer j1', { exact: true })).toBeVisible() // each worker's own result, not only the summary
  await expect(page.getByRole('log', { name: 'Live events' })).toContainText('request.completed')
  await expect(page.getByText('ended')).toBeVisible() // the stream stops by itself once the request is finished
})

test('shows how the agents worked together: plan graph, timeline and inspector', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-done')
  await page.getByRole('tab', { name: 'Flow' }).click()
  const graph = page.getByRole('group', { name: 'Plan graph' })
  await expect(graph.getByText('Final answer')).toBeVisible()
  await graph.getByRole('button', { name: /Job j2, Succeeded/ }).click()
  await expect(page).toHaveURL(/tab=flow&job=j2|job=j2&tab=flow/)
  await expect(page.locator('.inspector').getByText('Write it up')).toBeVisible()
  await expect(page.locator('.inspector').getByText('Worker answer j2')).toBeVisible()
  await page.getByRole('tab', { name: 'Timeline' }).click()
  const timeline = page.getByRole('group', { name: 'Timeline by agent' })
  await expect(timeline.getByRole('button', { name: /Job j1 attempt 1 on w1: Succeeded/ })).toBeVisible()
  await expect(timeline.getByText('completed')).toBeVisible()
})

test('shows what a reviewed Job was told, handed and spent, and the log commands', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-done?tab=flow')
  const graph = page.getByRole('group', { name: 'Plan graph' })
  await expect(graph.getByText('review ✓ pass · 1 rework')).toBeVisible()
  await expect(graph.getByText('summary ✂ 18 KB · 3 reads')).toBeVisible()
  await graph.getByRole('button', { name: /Job j2/ }).click()
  await expect(page.getByText('Brief (attempt 2)')).toBeVisible()
  await expect(page.getByText('Cite a source for each claim.').first()).toBeVisible()
  await expect(page.getByText('Total, 3 calls')).toBeVisible()
  await page.getByRole('tab', { name: 'Summary' }).click()
  await expect(page.getByRole('button', { name: 'Copy Kubernetes (Helm) command' })).toBeVisible()
  await expect(page.getByText(/kubectl logs .*grep -F r-done/)).toBeVisible()
})

test('reads the messages of a running request and keeps the tab across a reload', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-run?tab=messages')
  const list = page.getByRole('list', { name: 'Messages between agents' })
  await expect(list.getByText('Manager → w1')).toBeVisible()
  await expect(list.getByText('Search the sources')).toBeVisible()
  await page.reload()
  await expect(page.getByRole('tab', { name: 'Messages' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('list', { name: 'Messages between agents' })).toBeVisible()
})

test('follows every request on the live feed and opens an agent with the Jobs it ran', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Live feed', exact: true }).click()
  await expect(page.getByText('j1 Ready → Dispatched · attempt 1')).toBeVisible()
  await expect(page.getByText('live', { exact: true })).toBeVisible()
  await page.getByLabel('Event').selectOption('request')
  await expect(page.getByText('j1 Ready → Dispatched · attempt 1')).toBeHidden()
  await page.getByRole('link', { name: 'Agents', exact: true }).click()
  await page.getByRole('link', { name: 'worker-research' }).click()
  await expect(page.getByRole('heading', { name: 'Agent worker-research' })).toBeVisible()
  await expect(page.getByText('Find and read sources')).toBeVisible()
  await expect(page.getByText('j1 #1')).toBeVisible()
  await page.getByRole('link', { name: 'Capabilities', exact: true }).click()
  await expect(page.getByText('No available worker', { exact: false })).toBeHidden()
  await expect(page.getByText('2/4')).toBeVisible()
})

test('submits a request and opens it', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Requests', exact: true }).click() // not "All requests" on the Overview
  await page.getByRole('button', { name: 'New request' }).click()
  await page.getByRole('dialog').getByLabel('Prompt').fill('Compare queues and HTTP for job dispatch')
  await page.getByRole('dialog').getByRole('button', { name: 'Submit' }).click()
  await expect(page).toHaveURL(/#\/requests\/r-new$/)
})

test('cancels a running request after confirming', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-run')
  await page.getByRole('button', { name: 'Cancel request' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel request' }).click()
  await expect(page.getByText('Request cancelled')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Cancel request' })).toBeDisabled()
})

test('drains a worker, and the registry shows it draining', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Agents' }).click()
  const row = page.getByRole('row', { name: /worker-research/ })
  await row.getByRole('button', { name: 'Drain' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Drain' }).click()
  await expect(page.getByText('drain accepted: now Draining')).toBeVisible()
  await expect(row.getByText('Draining')).toBeVisible()
})

test('changes the concurrency of a worker and asks it to restart', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/agents/worker-research')
  await page.getByRole('button', { name: 'Change concurrency' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog).toContainText('It holds 2 Jobs now')
  await dialog.getByLabel('Jobs at once').fill('8')
  await dialog.getByRole('button', { name: 'Apply' }).click()
  await expect(page.getByText('override 8')).toBeVisible()
  await expect(page.getByText('2/8')).toBeVisible()
  await page.getByRole('button', { name: 'Restart' }).click()
  await dialog.getByRole('button', { name: 'Restart' }).click()
  await expect(page.getByText('restart requested', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Restart' })).toBeDisabled()
})

test('pauses a capability, warns on the Overview, and resumes it', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Capabilities' }).first().click()
  await page.getByRole('button', { name: 'Pause research' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Note (optional)').fill('bad model output')
  await dialog.getByRole('button', { name: 'Pause' }).click()
  await expect(page.getByRole('row', { name: /research/ })).toContainText('bad model output')
  await page.getByRole('link', { name: 'Overview' }).click()
  await expect(page.getByRole('alert').filter({ hasText: 'Paused: research' })).toBeVisible()
  await page.goto('/#/capabilities')
  await page.getByRole('button', { name: 'Resume research' }).click()
  await dialog.getByRole('button', { name: 'Resume' }).click()
  await expect(page.getByRole('button', { name: 'Pause research' })).toBeVisible()
})

test('replays a dead letter, which then leaves the pending queue', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Dead letters' }).click()
  await page.getByRole('row', { name: /retries_exhausted/ }).getByRole('button', { name: 'Replay' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Replay' }).click()
  await expect(page.getByText('Replayed: job j1, attempt 4')).toBeVisible()
  await expect(page.getByText('No dead letters match. That is good news.')).toBeVisible()
})

test('the Audit log shows the replay, and filters it out by action', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Dead letters' }).click()
  await page.getByRole('row', { name: /retries_exhausted/ }).getByRole('button', { name: 'Replay' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Replay' }).click()
  await expect(page.getByText('Replayed: job j1, attempt 4')).toBeVisible()
  await page.getByRole('link', { name: 'Audit log' }).click()
  await expect(page.getByRole('row', { name: /dlq\/\{dead_letter_id\}\/replay/ })).toBeVisible()
  await page.getByLabel('Action').fill('drain')
  await expect(page.getByText('No admin call matches these filters.')).toBeVisible()
  await expect(page).toHaveURL(/action=drain/)
})

test('makes a worker pool smaller, then restarts it', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Worker pools' }).click()
  const row = page.getByRole('row', { name: /^research/ })
  await expect(row).toContainText('stable')
  await row.getByRole('button', { name: 'Change research' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Workers').fill('1')
  await expect(dialog).toContainText('1 worker will leave')
  await dialog.getByRole('button', { name: 'Apply' }).click()
  await expect(dialog).toBeHidden()
  await expect(row).toContainText('draining 1, 1 Job left')
  await expect(row).toContainText('stable', { timeout: 10_000 }) // the next poll
  await row.getByRole('button', { name: 'Rolling restart research' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Rolling restart' }).click()
  await expect(row).toContainText('restarting, 0 of 1 done')
})

test('saves a configuration change after reviewing its diff, and keeps it in the history', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Configuration' }).click()
  await expect(page.getByRole('row', { name: /worker-review/ })).toContainText('older version')
  const field = page.getByLabel('limits.max_concurrency')
  await expect(field).toHaveValue('4')
  await field.fill('6')
  await page.getByRole('button', { name: 'Review 1 change' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByRole('row', { name: /limits.max_concurrency/ })).toContainText('6')
  await dialog.getByLabel('Note (optional)').fill('busier week')
  await dialog.getByRole('button', { name: 'Save as a new version' }).click()
  await expect(dialog).toBeHidden()
  await expect(page.getByRole('row', { name: /busier week/ })).toContainText('2 (active)')
  await expect(page.getByLabel('limits.max_concurrency')).toHaveValue('6')
})

test('issues a key that is shown once, then revokes it', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Tenants & keys' }).click()
  await page.getByRole('button', { name: 'Issue key' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByLabel('New key')).toHaveValue(/^das_e2e_once_/)
  await dialog.getByRole('button', { name: 'I have stored it' }).click()
  await expect(page.getByText(/das_e2e_once_/)).toHaveCount(0)
  const row = page.getByRole('row', { name: /fp-new1/ })
  await row.getByRole('button', { name: 'Revoke' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Revoke' }).click()
  await expect(row).toContainText('revoked')
})

test('compares two Requests side by side from Request detail', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.goto('/#/requests/r-done')
  await page.getByRole('button', { name: 'Compare with…' }).click()
  await page.getByRole('dialog').getByRole('button', { name: /r-run/ }).click()
  await expect(page).toHaveURL(/#\/compare\?a=r-done&b=r-run/)
  await expect(page.getByRole('table', { name: 'Totals of both Requests' })).toBeVisible()
  await expect(page.getByRole('table', { name: /Jobs of both Requests/ })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Final results' })).toBeVisible()
})

test('compares two stored eval runs task by task, then deletes one', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByRole('link', { name: 'Quality' }).click()
  await expect(page.getByRole('heading', { name: 'Quality' })).toBeVisible()
  await page.getByLabel('Select single-hard.json to compare').check()
  await page.getByLabel('Select das-hard.json to compare').check()
  await page.getByRole('button', { name: 'Compare the two selected' }).click()
  await expect(page.getByText('Comparing single-hard.json (single) with das-hard.json (das)')).toBeVisible()
  await expect(page).toHaveURL(/a=er_00000000000000a1&b=er_00000000000000b2/)
  const rows = page.getByRole('table', { name: 'Scores of each task in both runs' }).getByRole('row')
  await expect(rows).toHaveCount(25) // the header and the 24 tasks
  await page.getByRole('tab', { name: 'Reviewer stats' }).click()
  await expect(page.getByText(/Reviewer stats need Prometheus/)).toBeVisible()
  await page.getByRole('tab', { name: 'Eval runs' }).click()
  await page.getByRole('button', { name: 'Delete single-hard.json' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Delete' }).click()
  await expect(page.getByText('single-hard.json')).toHaveCount(0)
})

test('keeps a read-only key out of the admin pages', async ({ page }) => {
  await signIn(page, READER)
  await expect(page.getByRole('link', { name: 'Dead letters' })).toHaveCount(0)
  await page.goto('/#/dlq')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible() // redirected, not shown an error
  await expect(page.getByRole('link', { name: 'Live feed', exact: true })).toHaveCount(0)
  await expect(page.getByRole('link', { name: 'Audit log' })).toHaveCount(0)
  await expect(page.getByRole('link', { name: 'Quality' })).toHaveCount(0)
  await page.goto('/#/capabilities')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
})

test('a Gateway outage during a reload does not sign you out', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.route('**/v1/agents', (route) => route.abort())
  await page.reload()
  await expect(page.getByRole('alert')).toContainText('Your key is kept')
  await page.unroute('**/v1/agents')
  await page.reload()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible() // signed in again, without typing the key
})

test('remembers the colour mode across a reload', async ({ page }) => {
  await signIn(page, OPERATOR)
  await page.getByLabel('Colour mode').click()
  await page.getByRole('button', { name: 'Dark' }).click()
  await expect(page.locator('html')).toHaveAttribute('data-coreui-theme', 'dark')
  await page.reload()
  await expect(page.locator('html')).toHaveAttribute('data-coreui-theme', 'dark')
})
