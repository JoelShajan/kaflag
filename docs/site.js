// All setup instructions remain visible when JavaScript is disabled.
const choices = document.querySelector('.choices')
if (choices) {
  const panels = document.querySelectorAll('.install section')
  const select = index => {
    panels.forEach((panel, i) => {
      panel.hidden = i !== index
      choices.children[i].setAttribute('aria-pressed', i === index)
    })
  }
  choices.hidden = false
  panels.forEach((panel, i) => {
    panel.querySelector('h3').hidden = true
    choices.children[i].onclick = () => select(i)
  })
  select(0)
}

if (navigator.clipboard) {
  document.querySelectorAll('pre').forEach(block => {
    const button = document.createElement('button')
    button.className = 'copy'
    button.setAttribute('aria-label', 'Copy code')
    const icon = '<svg width="17" height="17" fill="none" stroke="currentColor" stroke-width="1.6" viewBox="0 0 20 20" aria-hidden="true"><rect x="7" y="7" width="11" height="11" rx="2"/><path d="M4 13a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2"/></svg>'
    button.innerHTML = icon
    button.onclick = async () => {
      try {
        await navigator.clipboard.writeText(block.querySelector('code').textContent)
        button.textContent = '✓'
        button.setAttribute('aria-label', 'Copied')
      } catch {
        window.getSelection().selectAllChildren(block.querySelector('code'))
        button.textContent = 'Ctrl+C'
        button.setAttribute('aria-label', 'Code selected. Copy manually')
      }
      setTimeout(() => {
        button.innerHTML = icon
        button.setAttribute('aria-label', 'Copy code')
      }, 1800)
    }
    block.append(button)
  })
}

const plot = document.querySelector('.plot')
if (plot) {
  // Four minutes of the demo topic sum from Prometheus, sampled every five seconds.
  const samples = plot.dataset.samples.split(',').map(Number)
  const last = samples.length - 1
  const x = i => i * 480 / last
  const y = value => 150 - value / 200
  const points = samples.map((value, i) => x(i) + ',' + y(value)).join(' ')
  plot.innerHTML = `
    <div class="ticks"><span>30k</span><span>20k</span><span>10k</span><span>0</span></div>
    <svg viewBox="0 0 480 150" preserveAspectRatio="none" aria-hidden="true">
      <defs>
        <linearGradient id="fill" x1="0" x2="0" y1="0" y2="1">
          <stop stop-color="#7658fc" stop-opacity=".32"/>
          <stop offset="1" stop-color="#7658fc" stop-opacity=".02"/>
        </linearGradient>
      </defs>
      <path d="M0 0H480M0 50H480M0 100H480M0 150H480" stroke="#e5e5f1" stroke-dasharray="4 4"/>
      <polygon points="0,150 ${points} 480,150" fill="url(#fill)"/>
      <polyline points="${points}" stroke="#6041ed" stroke-width="2.6" fill="none" stroke-linejoin="round" vector-effect="non-scaling-stroke"/>
    </svg>
    <div class="cursor"></div>
    <div class="times"><span>0:00</span><span>1:00</span><span>2:00</span><span>3:00</span><span>4:00</span></div>
    <input type="range" min="0" max="${last}" value="32" aria-label="Inspect recorded lag by elapsed time">`
  const control = plot.querySelector('input')
  const cursor = plot.querySelector('.cursor')
  const value = document.querySelector('.reading strong')
  const time = document.querySelector('.reading time')
  function show(i) {
    value.textContent = samples[i].toLocaleString('en-US')
    const seconds = i * 5
    time.textContent = new Date(seconds * 1000).toISOString().slice(14, 19)
    time.dateTime = 'PT' + seconds + 'S'
    cursor.style.left = 100 * i / last + '%'
    cursor.style.setProperty('--height', 100 * y(samples[i]) / 150 + '%')
    control.value = i
    control.setAttribute('aria-valuetext', seconds + ' seconds, ' + value.textContent + ' offsets')
  }
  control.oninput = () => show(control.valueAsNumber)
  control.onpointermove = e => {
    if (e.pointerType === 'mouse' && !e.buttons) {
      const bounds = control.getBoundingClientRect()
      show(Math.round((e.clientX - bounds.left) / bounds.width * last))
    }
  }
  show(control.valueAsNumber)
}
