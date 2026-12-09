import test from 'node:test';
import assert from 'node:assert';
import { createServer } from 'node:http';
import ETL, { SchemaType, DataFlowType } from '@tak-ps/etl';

// A minimal stand-in CloudTAK API (the Layer and the submit endpoint) that also serves the
// GeoJSON feed the task polls
const feed = {
    type: 'FeatureCollection',
    features: [
        { id: 'single', type: 'Feature', properties: { uniq: 'A' }, geometry: { type: 'Point', coordinates: [174, -41] } },
        { id: 'multi', type: 'Feature', properties: { uniq: 'B' }, geometry: { type: 'MultiPoint', coordinates: [[174, -41], [175, -42]] } },
        { id: 'collection', type: 'Feature', properties: { uniq: 'C' }, geometry: { type: 'GeometryCollection', geometries: [{ type: 'Point', coordinates: [174, -41] }, { type: 'Point', coordinates: [176, -43] }] } },
        // A source id that already ends in digits is read as a suffix, exactly as the legacy Styles did
        { id: 'Delay-555410', type: 'Feature', properties: { uniq: 'D' }, geometry: { type: 'Point', coordinates: [174, -41] } }
    ]
};
let port = 0;
const fakeLayer = () => ({
    id: 1, created: new Date().toISOString(), updated: new Date().toISOString(), connection: 1, username: null,
    uuid: 'test-uuid', permissions: [], name: 'etl-geojson', description: 'test layer', enabled: true, logging: false,
    task: 'etl-geojson', memory: 128, timeout: 60, priority: 'off', alarm_period: 60, alarm_evals: 1, alarm_points: 1,
    incoming: {
        layer: 1, created: new Date().toISOString(), updated: new Date().toISOString(), enabled_styles: false, styles: {},
        data: null, cron: null, ephemeral: {}, webhooks: false, config: {},
        environment: { URL: `http://127.0.0.1:${port}/feed.json`, RemoveID: false, Timeout: 5000, Retries: 0 }
    }
});
const submissions: Array<{ url: string; body: { schema?: string; features: Array<{ id: string; properties: { metadata: Record<string, unknown> } }> } }> = [];
const server = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/api/layer/1') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(fakeLayer()));
    } else if (req.method === 'GET' && req.url?.startsWith('/feed.json')) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(feed));
    } else if (req.method === 'POST' && req.url?.startsWith('/api/connection/1/submit')) {
        let raw = '';
        req.on('data', chunk => { raw += chunk; });
        req.on('end', () => {
            submissions.push({ url: req.url ?? '', body: JSON.parse(raw) });
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ status: 200, message: 'Submitted', submitted: 1 }));
        });
    } else {
        res.writeHead(404);
        res.end();
    }
});
await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
const address = server.address();
port = typeof address === 'object' && address ? address.port : 0;
process.env.ETL_API = `http://127.0.0.1:${port}`;
process.env.ETL_LAYER = '1';
process.env.ETL_TOKEN = 'etl.test-token';

const { default: Task, OUTPUT_SCHEMA_ID, idSuffix } = await import('../task.js');

test('submitted schema id is one the Task publishes', async () => {
    const task = await Task.init();
    const output = await task.schema(SchemaType.Output, DataFlowType.Incoming);
    const ids = ETL.namedSchemas(output).map((s: { id: string }) => s.id);
    assert.ok(ids.includes(OUTPUT_SCHEMA_ID), `Task publishes ${ids.join(', ')} but submits ${OUTPUT_SCHEMA_ID}`);
});

test('the Output schema describes idSuffix', async () => {
    const task = await Task.init();
    const output = await task.schema(SchemaType.Output, DataFlowType.Incoming);
    assert.ok(output.properties.idSuffix);
});

test('idSuffix reads the part suffix the way the legacy Styles did', () => {
    assert.equal(idSuffix('abc'), '');
    assert.equal(idSuffix('abc-0'), '-0');
    assert.equal(idSuffix('abc-gc-12'), '-gc-12');
    assert.equal(idSuffix('Delay-555410'), '-555410');
    assert.equal(idSuffix(undefined), '');
});

test('features are posted to the connection with the default schema and their id suffix', async () => {
    const task = await Task.init();
    await task.control();
    server.close();
    assert.equal(submissions.length, 1, 'one submission reached /api/connection/1/submit, not the legacy /cot endpoint');
    assert.equal(submissions[0].body.schema, 'default');
    const suffixById = Object.fromEntries(submissions[0].body.features.map(f => [f.id, f.properties.metadata.idSuffix]));
    assert.deepEqual(suffixById, {
        single: '',
        'multi-0': '-0',
        'multi-1': '-1',
        'collection-gc-0': '-gc-0',
        'collection-gc-1': '-gc-1',
        'Delay-555410': '-555410'
    });
    for (const f of submissions[0].body.features) assert.ok('uniq' in f.properties.metadata, 'source properties are kept');
});
