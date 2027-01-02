import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { afterEach, vi } from 'vitest'

// jsdom has no <canvas>. The chart's data is covered by the usage unit tests, so the chart itself is stubbed here.
vi.mock('@coreui/react-chartjs', () => ({ CChartBar: () => null, CChartLine: () => null }))

// Browser APIs that CoreUI reads and jsdom does not implement.
Object.defineProperty(window, 'matchMedia', {
  writable: true,
  value: (query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
    addListener: () => undefined,
    removeListener: () => undefined,
    dispatchEvent: () => false,
  }),
})

class ResizeObserverStub {
  observe = () => undefined
  unobserve = () => undefined
  disconnect = () => undefined
}
globalThis.ResizeObserver ??= ResizeObserverStub as unknown as typeof ResizeObserver

// jsdom lays nothing out, so a virtual list would see a scroll area of height 0 and draw no row. The Live feed's
// scroll area gets the height it has in a browser (ui/LiveTable.tsx).
const clientSize = (name: 'clientHeight' | 'clientWidth', size: number) => {
  const own = Object.getOwnPropertyDescriptor(Element.prototype, name)
  Object.defineProperty(HTMLElement.prototype, name, {
    configurable: true,
    get(this: HTMLElement) { return this.classList.contains('live-scroll') ? size : (own?.get?.call(this) ?? 0) },
  })
}
clientSize('clientHeight', 560)
clientSize('clientWidth', 1000)

afterEach(() => {
  cleanup()
  sessionStorage.clear()
  vi.unstubAllGlobals()
  window.location.hash = ''
})
