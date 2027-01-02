// A line chart of one or more series over shared labels, with the same numbers as a table a screen reader and the
// keyboard can reach (das-quality Req 6.5). Series differ by colour and by dash pattern, never by colour alone.
import { CChartLine } from '@coreui/react-chartjs'
import { useEffect, useState } from 'react'
import type { Chart } from '../lib/quality'
import { Section } from './parts'

const CHART_HEIGHT = 240
const PALETTE = ['--cui-link-color', '--cui-info', '--cui-warning', '--cui-success', '--cui-danger', '--cui-secondary']
const DASHES = [[], [6, 4], [2, 3], [10, 3, 2, 3], [1, 1], [12, 6]]

function readColors(): { series: string[]; text: string; grid: string } {
  const style = getComputedStyle(document.documentElement)
  const css = (name: string) => style.getPropertyValue(name).trim()
  return { series: PALETTE.map(css), text: css('--cui-secondary-color'), grid: css('--cui-border-color') }
}

function useThemeColors() {
  const [colors, setColors] = useState(readColors)
  useEffect(() => {
    const observer = new MutationObserver(() => setColors(readColors()))
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-coreui-theme'] })
    return () => observer.disconnect()
  }, [])
  return colors
}

interface Props {
  title: string
  chart: Chart
  /** How a value is written in the table, e.g. a ratio as a percentage. */
  format?: (v: number) => string
  empty?: string
}

export function ChartTable({ title, chart, format = (v) => String(v) }: Omit<Props, 'empty'>) {
  return (
    <details className="mt-2">
      <summary className="small">Show the numbers as a table</summary>
      <div className="table-responsive">
        <table className="table table-sm small mb-0">
          <caption className="visually-hidden">{title}, as a table</caption>
          <thead>
            <tr>
              <th scope="col">{chart.labels.length && /^\d{4}-\d{2}-\d{2}$/.test(chart.labels[0]) ? 'Day' : 'Run'}</th>
              {chart.series.map((s) => <th key={s.label} scope="col">{s.label}</th>)}
            </tr>
          </thead>
          <tbody>
            {chart.labels.map((label, i) => (
              <tr key={label}>
                <th scope="row" className="fw-normal">{label}</th>
                {chart.series.map((s) => <td key={s.label}>{s.values[i] == null ? '–' : format(s.values[i] as number)}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  )
}

export default function SeriesChartCard({ title, chart, format, empty = 'No data in this range.' }: Props) {
  const c = useThemeColors()
  const hasData = chart.series.some((s) => s.values.some((v) => v != null))
  return (
    <Section title={title}>
      {hasData ? (
        <>
          <div style={{ position: 'relative', height: CHART_HEIGHT }}>
            <CChartLine
              wrapper={false}
              aria-label={`${title}: ${chart.series.map((s) => s.label).join(', ')}. The numbers are in the table below.`}
              height={CHART_HEIGHT}
              data={{
                labels: chart.labels,
                datasets: chart.series.map((s, i) => ({
                  label: s.label,
                  data: s.values,
                  borderColor: c.series[i % c.series.length],
                  backgroundColor: c.series[i % c.series.length],
                  borderDash: DASHES[i % DASHES.length],
                  spanGaps: true,
                  tension: 0.2,
                })),
              }}
              options={{
                maintainAspectRatio: false,
                plugins: { legend: { display: chart.series.length > 1, labels: { color: c.text } } },
                scales: {
                  x: { grid: { display: false }, ticks: { color: c.text } },
                  y: { beginAtZero: true, grid: { color: c.grid }, ticks: { color: c.text } },
                },
              }}
            />
          </div>
          <ChartTable title={title} chart={chart} format={format} />
        </>
      ) : (
        <div className="text-body-secondary small">{empty}</div>
      )}
    </Section>
  )
}
