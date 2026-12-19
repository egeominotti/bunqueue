import { describe, expect, test } from 'bun:test';
import {
  BUN_CLI_SERVER,
  SERVER_HEALTH_CHECK,
  SERVER_RUNTIMES,
  dockerRunCommand,
} from '../docs/src/data/firstJob';
import { inlineFirstJobCode, inlineRawCodeImports } from '../docs/src/lib/llms-full';
import { toAgentMarkdown } from '../docs/src/lib/agent-markdown';

describe('inlineRawCodeImports', () => {
  test('replaces single-line and multiline Code components with the loaded source', async () => {
    const body = [
      "import { Code } from '@astrojs/starlight/components';",
      "import composeSource from '../../../../examples/demo/compose.yaml?raw';",
      "import scenarioSource from '../../../../examples/demo/scenario.ts?raw';",
      '',
      '<Code code={composeSource} lang="yaml" meta=\'title="compose.yaml"\' />',
      '<Code',
      '  code={scenarioSource}',
      '  lang="typescript"',
      '/>',
    ].join('\n');
    const sources: Record<string, string> = {
      '../../../../examples/demo/compose.yaml?raw': 'services:\n  app: {}\n',
      '../../../../examples/demo/scenario.ts?raw': "const result = 'PASS';\n",
    };

    const expanded = await inlineRawCodeImports(body, async (specifier) => sources[specifier]);

    expect(expanded).toContain('```yaml title="compose.yaml"\nservices:\n  app: {}\n```');
    expect(expanded).toContain("```typescript\nconst result = 'PASS';\n```");
    expect(expanded).not.toContain('?raw');
    expect(expanded).not.toContain('code={composeSource}');
    expect(expanded).toContain("import { Code } from '@astrojs/starlight/components';");
  });

  test('uses a longer fence when the imported source contains backticks', async () => {
    const body = 'import source from \'./sample.md?raw\';\n<Code code={source} lang="markdown" />';
    const expanded = await inlineRawCodeImports(body, () => '```ts\nconst value = 1;\n```\n');

    expect(expanded).toContain('````markdown\n```ts\nconst value = 1;\n```\n````');
  });

  test('fails closed when a raw import has no Code destination', async () => {
    const body = "import source from './sample.ts?raw';\n\nNothing renders it.";

    await expect(inlineRawCodeImports(body, () => 'const hidden = true;')).rejects.toThrow(
      'source is not rendered by a Code component'
    );
  });

  test('does not execute raw imports or Code components shown inside a fenced example', async () => {
    const body = [
      '````mdx',
      '```ts',
      "import fakeSource from './fake.ts?raw';",
      '```',
      '<Code code={fakeSource} lang="typescript" />',
      '````',
      "import realSource from './real.ts?raw';",
      '<Code code={realSource} lang="typescript" />',
    ].join('\n');
    const loaded: string[] = [];
    const expanded = await inlineRawCodeImports(body, (specifier) => {
      loaded.push(specifier);
      return 'const real = true;';
    });

    expect(loaded).toEqual(['./real.ts?raw']);
    expect(expanded).toContain("import fakeSource from './fake.ts?raw';");
    expect(expanded).toContain('<Code code={fakeSource} lang="typescript" />');
    expect(expanded).toContain('```typescript\nconst real = true;\n```');
  });
});

describe('inlineFirstJobCode', () => {
  test('expands first-job components and shared server commands into fences', () => {
    const node = SERVER_RUNTIMES.find((runtime) => runtime.id === 'node');
    if (!node) throw new Error('Missing the Node.js first-job example');
    const body = [
      '1. **Start the server.**',
      '',
      '   <Code code={dockerRunCommand()} lang="bash" />',
      '',
      '   <Code code={SERVER_HEALTH_CHECK} lang="bash" />',
      '',
      '<FirstJobCode runtime="node" part="install" />',
      '',
      '<FirstJobCode runtime="node" part="files" />',
      '',
      '<FirstJobCode runtime="node" part="run" />',
      '',
      '<Code code={BUN_CLI_SERVER} lang="bash" />',
      '',
      'Or run it directly: <code>{BUN_CLI_SERVER}</code>.',
      '',
      "It prints <code>{'Processing: hello@example.com'}</code>.",
      '',
      '```mdx',
      '<FirstJobCode runtime="node" part="files" />',
      '```',
    ].join('\n');

    const expanded = inlineFirstJobCode(body);

    // Inside a list item, every line of the fence keeps the item's indentation.
    expect(expanded).toContain(
      `   \`\`\`bash\n${dockerRunCommand()
        .split('\n')
        .map((line) => `   ${line}`)
        .join('\n')}\n   \`\`\``
    );
    expect(expanded).toContain(`   \`\`\`bash\n   ${SERVER_HEALTH_CHECK}\n   \`\`\``);
    expect(expanded).toContain(`\`\`\`bash\n${node.install}\n\`\`\``);
    expect(expanded).toContain(`\`\`\`javascript title="jobs.mjs"\n${node.files[0].code}\n\`\`\``);
    expect(expanded).toContain(`\`\`\`bash\n${node.run}\n\`\`\``);
    expect(expanded).toContain(`\`\`\`bash\n${BUN_CLI_SERVER}\n\`\`\``);
    expect(expanded).toContain(`Or run it directly: \`${BUN_CLI_SERVER}\`.`);
    expect(expanded).toContain('It prints `Processing: hello@example.com`.');
    // An example shown inside a fence stays as written.
    expect(expanded).toContain('```mdx\n<FirstJobCode runtime="node" part="files" />\n```');
    expect(expanded.match(/<FirstJobCode/g)).toHaveLength(1);
    expect(expanded).not.toMatch(/<Code\b/);
    expect(expanded).not.toContain('<code>{');
  });

  test('fails closed on an unknown runtime', () => {
    expect(() => inlineFirstJobCode('<FirstJobCode runtime="cobol" part="files" />')).toThrow(
      /Unknown first-job runtime/
    );
  });
});

describe('toAgentMarkdown', () => {
  test('renders multiline TldrCard, DecisionGrid, and >40-line 2D diagrams without leaking JSX', () => {
    const paddingNodes = Array.from(
      { length: 42 },
      (_, i) => `    { id: 'n${i}', label: 'Node ${i}', x: 10, y: ${i * 10} },`
    ).join('\n');
    const mdx = [
      "import TldrCard from '@components/diagrams/TldrCard.astro';",
      "import DecisionGrid from '@components/diagrams/DecisionGrid.astro';",
      "import StateDiagram from '@components/diagrams/StateDiagram.astro';",
      '',
      '<TldrCard',
      '  items={[',
      "    'One API across embedded and TCP modes.',",
      "    'Priority > 0 moves jobs ahead of FIFO order.',",
      '  ]}',
      '/>',
      '',
      '<DecisionGrid',
      '  cards={[',
      "    { title: 'Embedded SQLite', summary: 'Single Bun process.', href: '/guide/quickstart/' },",
      "    { title: 'TCP Server', summary: 'Multi-language cluster.' },",
      '  ]}',
      '/>',
      '',
      '<StateDiagram',
      '  eyebrow="lifecycle"',
      '  title="Job states from admission to settlement"',
      '  caption="Jobs with priority > 0 report prioritized while queued."',
      '  nodes={[',
      paddingNodes,
      '  ]}',
      '/>',
      '',
      '```mdx',
      '<StateDiagram title="Literal code example" nodes={[]} />',
      '```',
    ].join('\n');

    const md = toAgentMarkdown(mdx, { site: 'https://bunqueue.dev' });

    expect(md).toContain('**In 30 seconds**');
    expect(md).toContain('- One API across embedded and TCP modes.');
    expect(md).toContain('- Priority > 0 moves jobs ahead of FIFO order.');
    expect(md).toContain(
      '- [Embedded SQLite](https://bunqueue.dev/guide/quickstart/): Single Bun process.'
    );
    expect(md).toContain('- **TCP Server**: Multi-language cluster.');
    expect(md).toContain(
      '*[Interactive state diagram: Job states from admission to settlement - Jobs with priority > 0 report prioritized while queued - open the HTML page to view it.]*'
    );
    expect(md).not.toContain('<TldrCard');
    expect(md).not.toContain('<DecisionGrid');
    expect(md).not.toContain("id: 'n0'");
    // Literal JSX inside a fenced code block stays intact.
    expect(md).toContain('```mdx\n<StateDiagram title="Literal code example" nodes={[]} />\n```');
  });

  test('renders K8sIsoDiagram, OpsIsoDiagram, and DocIsoDiagram with stripped HTML and decoded entities', () => {
    const mdx = [
      '<K8sIsoDiagram variant="cluster" eyebrow="HA" title="Stateless pods" caption="<strong>Zero Redis:</strong> uses <code>PostgreSQL 19</code>." />',
      '',
      '<OpsIsoDiagram variant="server-ports" eyebrow="Server" title="Two ports" caption="<strong>TCP</strong> <code>:6789</code> &amp; HTTP <code>:6790</code>." />',
      '',
      '<DocIsoDiagram id="guide/queue/deduplication" />',
      '',
      '<DocIsoDiagram id="api/types" />',
    ].join('\n');

    const md = toAgentMarkdown(mdx, { site: 'https://bunqueue.dev' });

    expect(md).toContain(
      '*[Interactive k8s iso diagram: Stateless pods - Zero Redis: uses PostgreSQL 19 - open the HTML page to view it.]*'
    );
    expect(md).toContain(
      '*[Interactive ops iso diagram: Two ports - TCP :6789 & HTTP :6790 - open the HTML page to view it.]*'
    );
    expect(md).toContain('{ id, ttl }');
    expect(md).toContain('Queue<Data, Result>');
    expect(md).not.toMatch(/<(?:strong|code|K8sIsoDiagram|OpsIsoDiagram|DocIsoDiagram)\b/);
    expect(md).not.toMatch(/&(?:amp|lt|gt|#123|#125);/);
  });

  test('renders BenchIsoDiagram, BenchIsoChart, BenchScorecard, BenchMetricBars, and BenchCompareTable cleanly', () => {
    const mdx = [
      '<BenchScorecard title="Executive benchmark scorecard" />',
      '',
      '<BenchIsoChart variant="throughput" eyebrow="3D Chart" title="In-memory throughput pillars" caption="<strong>Up to 4x faster</strong> bulk adds." />',
      '',
      '<BenchIsoDiagram variant="rig" eyebrow="Test Rig" title="Pinned CCD silicon isolation" caption="<strong>Zero shared cores:</strong> broker on CCD0, clients on CCD1." />',
      '',
      '<BenchMetricBars section="memory-throughput" title="Throughput in RAM" />',
      '',
      '<BenchCompareTable mode="memory" title="In-memory results" />',
    ].join('\n');

    const md = toAgentMarkdown(mdx, { site: 'https://bunqueue.dev' });

    expect(md).toContain(
      '*[Interactive bench scorecard: Executive benchmark scorecard - open the HTML page to view it.]*'
    );
    expect(md).toContain(
      '*[Interactive bench iso chart: In-memory throughput pillars - Up to 4x faster bulk adds - open the HTML page to view it.]*'
    );
    expect(md).toContain(
      '*[Interactive bench iso diagram: Pinned CCD silicon isolation - Zero shared cores: broker on CCD0, clients on CCD1 - open the HTML page to view it.]*'
    );
    expect(md).toContain(
      '*[Interactive bench metric bars: Throughput in RAM - open the HTML page to view it.]*'
    );
    expect(md).toContain('| Scenario | bunqueue | BullMQ on Node.js | BullMQ on Bun |');
    expect(md).toContain('Add jobs in bulk (100 per call)');
    expect(md).not.toMatch(
      /<(?:strong|BenchIsoDiagram|BenchIsoChart|BenchScorecard|BenchMetricBars|BenchCompareTable)\b/
    );
    expect(() => toAgentMarkdown('<BenchCompareTable mode="invalid" />')).toThrow(
      /Unsupported BenchCompareTable mode/
    );
  });

  test('renders MetricBars as Markdown tables, DecisionGrid criteria, and ApiVersionsList without JSX leaks', () => {
    const mdx = [
      '<MetricBars',
      '  title="Throughput"',
      '  rows={[',
      "    { label: 'Bulk add', display: '250,857 jobs/s', value: 250857, note: '3.87x vs BullMQ' },",
      '  ]}',
      '/>',
      '',
      '<DecisionGrid',
      '  cards={[',
      "    { title: 'PostgreSQL', summary: 'Multi-broker HA.', bestFor: 'K8s fleets', avoidWhen: 'Single script' },",
      '  ]}',
      '/>',
      '',
      '<ApiVersionsList />',
    ].join('\n');

    const md = toAgentMarkdown(mdx, { site: 'https://bunqueue.dev' });

    expect(md).toContain('**Throughput**');
    expect(md).toContain('| Metric | Value | Detail |');
    expect(md).toContain('| Bulk add | 250,857 jobs/s | 3.87x vs BullMQ |');
    expect(md).toContain('Best for: K8s fleets');
    expect(md).toContain('Skip if: Single script');
    expect(md).toContain('https://bunqueue.dev/reference/');
    expect(md).not.toMatch(/<(?:MetricBars|DecisionGrid|ApiVersionsList)\b/);

    // Attribute scanner ignores attribute-like text inside another quoted attribute value.
    const nested = toAgentMarkdown(
      `<OpsIsoDiagram caption='Example with title="fake" inside' title="Real Diagram" />`,
      { site: 'https://bunqueue.dev' }
    );
    expect(nested).toContain('Interactive ops iso diagram: Real Diagram');
  });
});
