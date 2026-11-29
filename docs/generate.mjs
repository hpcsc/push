// Writes failures.md and interactions.svg from the data and the drawing code in failure-map.html, so that the
// three files show the same points, failures and diagram. Run it with `task docs` after a change to the page.
import { readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const html = readFileSync(join(here, 'failure-map.html'), 'utf8')
const start = html.indexOf('// <shared>')
const end = html.indexOf('// </shared>')
if (start < 0 || end < start) throw new Error('failure-map.html has no <shared> block')

const shared = new Function(`${html.slice(start, end)}
return { ACTORS, STEPS, GROUPS, FAILURES, CLOSE_CODES, drawInteractions }`)()

writeFileSync(join(here, 'interactions.svg'), `${shared.drawInteractions({ standalone: true })}\n`)
writeFileSync(join(here, 'failures.md'), markdown(shared))

function markdown({ ACTORS, STEPS, GROUPS, FAILURES, CLOSE_CODES }) {
  const kinds = { break: 'Breaks', detect: 'Detects', handle: 'Handles', recover: 'Recovers' }
  const slug = (text) => text.toLowerCase().replace(/[^a-z0-9 -]/g, '').replaceAll(' ', '-')
  const stepHeading = (step) => `${step.id}. ${step.title}`
  const stepLink = (id) => {
    const step = STEPS.find((s) => s.id === id)
    return `[${stepHeading(step)}](#${slug(stepHeading(step))})`
  }
  const failureLink = (id) => {
    const failure = FAILURES.find((f) => f.id === id)
    return `[${failure.short}](#${slug(failure.title)})`
  }
  const code = (files) => files.map((file) => `\`${file}\``).join(', ')

  const lines = [
    '# How the Push Client and Server Handle Each Failure',
    '',
    `The browser client \`@hpcsc/push\` and the Go server \`github.com/hpcsc/push\` interact at ${STEPS.length} points in the life of a connection. This page shows each point, and how each side handles ${FAILURES.length} failures at those points.`,
    '',
    'An interactive version of this page is in [`failure-map.html`](failure-map.html): a click on a failure marks its arrows in the diagram. GitHub shows that file as source text, so open it in a browser, or at <https://hpcsc.github.io/push/failure-map.html> when GitHub Pages serves the `docs` folder.',
    '',
    '## The Interaction Points',
    '',
    '![The browser client, the load balancer, the push server and your service, with a numbered arrow for each interaction](interactions.svg)',
    '',
    'Each numbered arrow is one interaction point. An arrow to the right is a request of the browser, and an arrow to the left is an answer or a message of the server. The arrows with no number are calls inside one side. The blue boxes come from the module, and the yellow boxes are the code of your project.',
    '',
  ]

  for (const step of STEPS) {
    const route = step.both ? `${ACTORS[step.from]} ⇄ ${ACTORS[step.to]}` : `${ACTORS[step.from]} → ${ACTORS[step.to]}`
    const here = FAILURES.filter((f) => f.steps.includes(step.id)).map((f) => failureLink(f.id))
    lines.push(
      `### ${stepHeading(step)}`, '',
      `${route}.`, '',
      '```text', step.wire, '```', '',
      ...step.points.map((point) => `- ${point}`), '',
      here.length ? `Failures at this point: ${here.join(', ')}.` : 'None of the failures below starts at this point.', '',
      `Code: ${code(step.files)}.`, '',
    )
  }

  lines.push(
    '## The Failures', '',
    'Each failure shows what breaks, what detects it, what handles it, and how the client recovers. The settings show the defaults of `push.DefaultSettings()`.', '',
  )
  for (const group of GROUPS) {
    lines.push(`### ${group.title}`, '')
    for (const failure of FAILURES.filter((f) => f.group === group.id)) {
      lines.push(
        `#### ${failure.title}`, '',
        failure.lede, '',
        '| Stage | Who | What happens |',
        '| --- | --- | --- |',
        ...failure.timeline.map(([kind, actor, text]) => `| ${kinds[kind]} | ${ACTORS[actor]} | ${text} |`), '',
        `Points: ${failure.steps.toSorted((a, b) => a - b).map(stepLink).join(', ')}.`, '',
      )
      if (failure.settings.length) {
        lines.push(
          '| Setting | Default | Rule |',
          '| --- | --- | --- |',
          ...failure.settings.map(([name, value, note]) => `| \`${name}\` | ${value} | ${note} |`), '',
        )
      }
      lines.push(`Code: ${code(failure.files)}.`, '')
    }
  }

  lines.push(
    '## Close Codes', '',
    'The server closes a socket with a code that tells the client what to do next. Code `4900` is the only code that the client sends.', '',
    '| Code | Sent by | Meaning | What the client does | Failure |',
    '| --- | --- | --- | --- | --- |',
    ...CLOSE_CODES.map(([value, by, meaning, action, id]) => `| \`${value}\` | ${by} | ${meaning} | ${action} | ${failureLink(id)} |`),
  )
  return `${lines.join('\n')}\n`
}
